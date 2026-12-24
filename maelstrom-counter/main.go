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

	kv := maelstrom.NewSeqKV(node)
	var kvMtx sync.Mutex

	ctx := context.Background()

	node.Handle("add", func(msg maelstrom.Message) error {
		var body AddBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		nodeID := node.ID()
		delta := body.Delta

		kvMtx.Lock()
		curVal, err := kv.ReadInt(ctx, nodeID)
		kvMtx.Unlock() 

		if err != nil {
			kv.Write(ctx, nodeID, 0)
			curVal = 0
		}

		nextVal := curVal + delta

		if err := kv.Write(ctx, nodeID, nextVal); err != nil {
			return err
		}

		ack := AddOk { Type: "add_ok" }

		return node.Reply(msg, ack)
	})

	node.Handle("read", func(msg maelstrom.Message) error {
		nodeID := node.ID()

		kvMtx.Lock()
		val, err := kv.ReadInt(ctx, nodeID)
		kvMtx.Unlock()

		if err != nil {
			return err
		}

		ack := ReadOk{
			Type: "read_ok",
			Value: val,
		}

		return node.Reply(msg, ack)
	})

	if err := node.Run(); err != nil {
		log.Fatal(err)
	}
}