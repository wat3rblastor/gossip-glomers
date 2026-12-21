package main

import (
	"encoding/json"
	"log"
	"sync"
	"slices"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type BroadcastBody struct {
	Type string `json:"type"`
	Message int `json:"message"`
}

type BroadcastOk struct {
	Type string `json:"type"`
}

type ReadBody struct {
	Type string `json:"type"`
}

type ReadOk struct {
	Type string `json:"type"`
	Messages []int `json:"messages"`
}

type TopologyBody struct {
	Type string `json:"type"`
	Topology map[string][]string `json:"topology"`
}

type TopologyOk struct {
	Type string `json:"type"`
}

type NeighborBroadcastBody struct {
	Type string `json:"type"`
	Messages []int `json:"messages"`
}

type NeighborBroadcastOk struct {
	Type string `json:"type"`
	AddedMessages []int `json:"added_messages"`
}

func main() {
	n := maelstrom.NewNode()

	var nodeMtx sync.Mutex
	var nodeMsgs []int

	var neighborMtx sync.Mutex
	neighborMsgs := make(map[string][]int)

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
		nodeIDs := n.NodeIDs()
		
		for _, neighborID := range nodeIDs {
			if nodeID == neighborID {
				continue
			}

			var gossipBody NeighborBroadcastBody

			nodeMtx.Lock()
			var gossipBodyMsgs []int

			for _, msg := range nodeMsgs {
				neighborMtx.Lock()

				if slices.Contains(neighborMsgs[neighborID], msg) {
					neighborMtx.Unlock()
					continue
				}

				gossipBodyMsgs = append(gossipBodyMsgs, msg)
				neighborMtx.Unlock()
			}

			gossipBody.Type = "neighbor_broadcast"
			gossipBody.Messages = gossipBodyMsgs

			nodeMtx.Unlock()

			n.RPC(neighborID, gossipBody, func(msg maelstrom.Message) error {
				// Unmarshall message
				var neighborOk NeighborBroadcastOk
				if err := json.Unmarshal(msg.Body, &neighborOk); err != nil {
					return err
				}

				// Update neighbor state
				neighborMtx.Lock()
				for _, msg := range neighborOk.AddedMessages {
					neighborMsgs[neighborID] = append(neighborMsgs[neighborID], msg)
				}

				neighborMtx.Unlock()

				return nil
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

		ack := TopologyOk{
			Type: "topology_ok",
		}
		return n.Reply(msg, ack)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}