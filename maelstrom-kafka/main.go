package main

import (
	"log"
	"sync"
	"context"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	ctx := context.Background()

	// Idx is the offsets, msg is the value
	store := make(map[string][]int)
	var storeMtx sync.Mutex

	// Stores the idx of the first uncommitted log
	committedOffsets := maelstrom.NewSeqKV(n)
	
	n.Handle("send", func(msg maelstrom.Message) error {
		var body SendBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body.Key
		val := body.Msg

		storeMtx.Lock()
		store[key] = append(store[key], val)
		offset := len(store[key]) - 1
		storeMtx.Unlock()

		ack := SendOk{
			Type: "send_ok",
			Offset: offset,
		}

		return n.Reply(msg, ack)
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body PollBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		offsets := body.Offsets

		msgs := make(map[string][][]int)

		for key, offset := range offsets {
			storeMtx.Lock()
			for idx, val := range store[key] {
				if idx < offset {
					continue
				}

				msgs[key] = append(msgs[key], []int{idx, val})
			}
			storeMtx.Unlock()
		}

		ack := PollOk{
			Type: "poll_ok",
			Msgs: msgs,
		}

		return n.Reply(msg, ack)
	})

	n.Handle("commit_offsets", func(msg maelstrom.Message) error {
		var body CommitOffsetsBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		offsets := body.Offsets

		for key, offset := range offsets {
			for {
				curOffset, err := committedOffsets.ReadInt(ctx, key)
			
				if err != nil {
					curOffset = 0
				}

				nextOffset := max(offset, curOffset)

				err = committedOffsets.CompareAndSwap(ctx, key, curOffset, nextOffset, true)
				if err == nil {
					break
				}
			}
		}

		ack := CommitOffsetsOk{
			Type: "commit_offsets_ok",
		}

		return n.Reply(msg, ack)
	})

	n.Handle("list_committed_offsets", func(msg maelstrom.Message) error {
		var body ListCommittedOffsetsBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		keys := body.Keys

		offsets := make(map[string]int)

		for _, key := range keys {
			offset, err := committedOffsets.ReadInt(ctx, key)
			
			if err != nil {
				continue
			}
			
			offsets[key] = offset
		}

		ack := ListCommittedOffsetsOk{
			Type: "list_committed_offsets_ok",
			Offsets: offsets,
		}

		return n.Reply(msg, ack)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}