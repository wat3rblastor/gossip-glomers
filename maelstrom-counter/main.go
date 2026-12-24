package main

import (
	"log"
	"sync"
	"context"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type AddBody struct {
	Type string `json:"type"`
	Delta int `json:"delta"`
}

type AddOk struct {
	Type string `json:"type"`
}

type ReadOk struct {
	Type string `json:"type"`
	Value int `json:"value"`
}

func main() {
	node := maelstrom.NewNode()

	var kvMtx sync.Mutex
	kv := maelstrom.NewSeqKV(node)

	ctx := context.Background()

	node.Handle("add", func(msg maelstrom.Message) error {
		nodeID := node.ID()

		var body AddBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		delta := body.Delta

		kvMtx.Lock()
		curVal, err := kv.ReadInt(ctx, nodeID)

		if err != nil {
			kv.Write(ctx, nodeID, 0)
			curVal = 0
		}

		nextVal := curVal + delta

		if err := kv.Write(ctx, nodeID, nextVal); err != nil {
			return err
		}
		kvMtx.Unlock()

		ack := AddOk { Type: "add_ok" }

		return node.Reply(msg, ack)
	})

	node.Handle("read", func(msg maelstrom.Message) error {
		nodeID := node.ID()
		nodeIDs := node.NodeIDs()
		counter := 0

		for _, id := range nodeIDs {
			val, err := kv.ReadInt(ctx, id)

			if err != nil {
				if id == nodeID {
					return err
				}
				// If the other nodes are not initiated, we ignore
				val = 0
			}

			counter += val
		}

		ack := ReadOk{
			Type: "read_ok",
			Value: counter,
		}

		return node.Reply(msg, ack)
	})

	if err := node.Run(); err != nil {
		log.Fatal(err)
	}
}