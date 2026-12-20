package main

import (
	"encoding/json"
	"log"
	"slices"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	count := 0
	var mtx sync.Mutex

	n.Handle("generate", func(msg maelstrom.Message) error {
		// Unmarshal JSON
		var body map[string] any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		nodeIDs := n.NodeIDs()
		numNodes := len(nodeIDs)

		nodeID := n.ID()
		idx := slices.Index(nodeIDs, nodeID)

		body["type"] = "generate_ok" 
		mtx.Lock()
		body["id"] = numNodes * count + idx
		count++
		mtx.Unlock()

		return n.Reply(msg, body)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}