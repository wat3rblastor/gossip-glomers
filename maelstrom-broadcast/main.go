package main

import (
	"encoding/json"
	"log"
	"sync"
	"slices"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"

)

func main() {
	n := maelstrom.NewNode()

	var nodeMtx sync.Mutex
	var nodeMsgs []int

	var neighborMtx sync.Mutex
	neighborMsgs := make(map[string][]int)

	var topologyMtx sync.Mutex
	topology := make(map[string][]string)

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
			gossipBody := createNeighborBroadcastBody(nodeMsgs, neighborMsgs[neighborID], &nodeMtx, &neighborMtx)

			n.RPC(neighborID, gossipBody, func(msg maelstrom.Message) error {
				return neighborBroadcastHandler(msg, &neighborMtx, neighborMsgs[neighborID])
			})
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

		var addedMessages []int

		// Handle node internal state
		nodeMtx.Lock()

		for _, message := range body.Messages {
			if (!slices.Contains(nodeMsgs, message)) {
				nodeMsgs = append(nodeMsgs, message)
				addedMessages = append(addedMessages, message)
			}
		}

		nodeMtx.Unlock()

		// Continue broadcast to neighbors
		nodeID := n.ID()
		srcID := msg.Src

		topologyMtx.Lock()
		neighborIDs := topology[nodeID]
		topologyMtx.Unlock()

		for _, neighborID := range neighborIDs {
			if neighborID == srcID {
				continue
			}

			for _, neighborID := range neighborIDs {
				gossipBody := createNeighborBroadcastBody(nodeMsgs, neighborMsgs[neighborID], &nodeMtx, &neighborMtx)

				n.RPC(neighborID, gossipBody, func(msg maelstrom.Message) error {
					return neighborBroadcastHandler(msg, &neighborMtx, neighborMsgs[neighborID])
				})
			}
		}

		ack := NeighborBroadcastOk{
			Type: "neighbor_broadcast_ok",
			AddedMessages: addedMessages,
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
			Type: "read_ok",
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
		topology = body.Topology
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