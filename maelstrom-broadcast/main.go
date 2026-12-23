package main

import (
	"encoding/json"
	"log"
	"slices"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func message_sender(n *maelstrom.Node, ch chan NeighborMsg, neighborMtx *sync.Mutex, neighborMsgs map[string][]int) {
	ticker := time.NewTicker(500 * time.Millisecond)

	var buffer []NeighborMsg

	for {
		select {
		case <-ticker.C:
			for _, neighborMsg := range buffer {
				n.RPC(neighborMsg.NeighborID, neighborMsg.Body, func(msg maelstrom.Message) error {
					return neighborBroadcastHandler(msg, neighborMtx, neighborMsgs, neighborMsg.NeighborID, neighborMsg.Body.Messages)
				})
			}
		case neighborMsg := <-ch:
			buffer = append(buffer, neighborMsg)
		}
	}
}

func main() {
	n := maelstrom.NewNode()

	var nodeMtx sync.Mutex
	var nodeMsgs []int

	var neighborMtx sync.Mutex
	neighborMsgs := make(map[string][]int)

	var topologyMtx sync.Mutex
	topology := make(map[string][]string)

	ch := make(chan NeighborMsg)

	go message_sender(n, ch, &neighborMtx, neighborMsgs)

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		// Unmarshall JSON
		var body BroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Handle node internal state
		nodeMtx.Lock()
		nodeMsgs = append(nodeMsgs, body.Message)
		nodeMtx.Unlock()

		// Handle gossip protocol
		nodeID := n.ID()

		topologyMtx.Lock()
		neighborIDs := topology[nodeID]
		topologyMtx.Unlock()

		for _, neighborID := range neighborIDs {
			nodeMtx.Lock()
			gossipBody := createNeighborBroadcastBody(nodeMsgs, neighborMsgs, neighborID, &neighborMtx)
			nodeMtx.Unlock()

			if len(gossipBody.Messages) == 0 {
				continue
			}

			neighborMsg := NeighborMsg{
				NeighborID: neighborID,
				Body: gossipBody,
			}

			ch <- neighborMsg
		}

		ack := BroadcastOk{Type: "broadcast_ok"}
		return n.Reply(msg, ack)
	})

	n.Handle("neighbor_broadcast", func(msg maelstrom.Message) error {
		// Unmarshall message
		var body NeighborBroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Handle node internal state
		nodeMtx.Lock()

		for _, message := range body.Messages {
			if !slices.Contains(nodeMsgs, message) {
				nodeMsgs = append(nodeMsgs, message)
			}
		}

		nodeMtx.Unlock()

		ack := NeighborBroadcastOk{
			Type: "neighbor_broadcast_ok",
		}
		return n.Reply(msg, ack)
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body ReadBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		nodeMtx.Lock()
		ack := ReadOk{
			Type:     "read_ok",
			Messages: nodeMsgs,
		}
		nodeMtx.Unlock()
		return n.Reply(msg, ack)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		var body TopologyBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		topologyMtx.Lock()
		nodeIDs := n.NodeIDs()

		for _, nodeID := range nodeIDs {
			for _, neighborID := range nodeIDs {
				if nodeID == neighborID {
					continue
				}
				topology[nodeID] = append(topology[nodeID], neighborID)
			}
		}

		topologyMtx.Unlock()

		ack := TopologyOk{
			Type: "topology_ok",
		}
		return n.Reply(msg, ack)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
