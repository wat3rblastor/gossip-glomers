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

	var mtx sync.Mutex
	var messages []int

	var nMtx sync.Mutex
	var neighborMessages map[string][]int

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		// Unmarshall message
		var body map[string] any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Handle node internal state
		mtx.Lock()
		messages = append(messages, int(body["message"].(float64)))
		mtx.Unlock()
		
		delete(body, "message")

		body["type"] = "broadcast_ok"

		// Handle gossip protocol
		nodeID := n.ID()
		nodeIDs := n.NodeIDs()
		
		for _, neighborID := range nodeIDs {
			if nodeID == neighborID {
				continue
			}

			gossipBody := make(map[string]any)

			mtx.Lock()
			
			var neighborBroadcastMsgs []int

			for _, msg := range messages {
				nMtx.Lock()

				if slices.Contains(neighborMessages[neighborID], msg) {
					nMtx.Unlock()
					continue
				}

				neighborBroadcastMsgs = append(neighborBroadcastMsgs, msg)
				nMtx.Unlock()
			}

			gossipBody["type"] = "neighbor_broadcast"
			gossipBody["messages"] = neighborBroadcastMsgs

			mtx.Unlock()

			n.RPC(neighborID, gossipBody, func(msg maelstrom.Message) error {
				// Unmarshall message
				var body map[string] any
				if err := json.Unmarshal(msg.Body, &body); err != nil {
					return err
				}

				// Update neighbor state
				nMtx.Lock()
				added_messages := body["added_messages"].([]interface{})

				for _, msg := range added_messages {
					neighborBroadcastMsgs = append(neighborBroadcastMsgs, int(msg.(float64)))
				}

				nMtx.Unlock()

				return nil
			})
		}
		
		return n.Reply(msg, body)
	})

	n.Handle("neighbor_broadcast", func(msg maelstrom.Message) error {
		// Unmarshall message
		var body map[string] any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		fNewMessages := body["messages"].([]interface{})
		newMessages := []int{}
		for _, msg := range fNewMessages {
			newMessages = append(newMessages, int(msg.(float64)))
		}

		var addedMessages []int

		// Handle node internal state
		mtx.Lock()

		for _, message := range newMessages {
			if (!slices.Contains(messages, message)) {
				messages = append(messages, message)
				addedMessages = append(addedMessages, message)
			}
		}

		mtx.Unlock()

		// Format response
		body["type"] = "neighbor_broadcast_ok"
		delete(body, "messages")
		body["added_messages"] = addedMessages

		// Send reply
		return n.Reply(msg, body)
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string] any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mtx.Lock()
		body["messages"] = messages
		mtx.Unlock()
		
		body["type"] = "read_ok"

		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		var body map[string] any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		
		body["type"] = "topology_ok"
		delete(body, "topology")

		return n.Reply(msg, body)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}