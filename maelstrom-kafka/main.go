package main

import (
	"log"
	"context"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	ctx := context.Background()

	// Contains a map of string to slices
	// Within the slice, the index is the offset, the value is the msg
	store := maelstrom.NewLinKV(n)

	// Contains a map of string to int
	// Stores the idx of the last committed offset
	committedOffsets := maelstrom.NewSeqKV(n)
	
	n.Handle("send", func(msg maelstrom.Message) error {
		var body SendBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body.Key
		val := body.Msg

		var offset int

		for {
			var logs []int
			var newLogs []int

			err := store.ReadInto(ctx, key, &logs)
			if err == nil {
				newLogs = logs
			}
			
			newLogs = append(newLogs, val)
			offset = len(newLogs) - 1

			err = store.CompareAndSwap(ctx, key, logs, newLogs, true)

			if err == nil {
				break
			}
		}
		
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

			var logs []int
			err := store.ReadInto(ctx, key, &logs)

			if err != nil {
				continue
			}

			for idx := offset; idx < len(logs); idx++ {
				msgs[key] = append(msgs[key], []int{idx, logs[idx]})
			}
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

				if offset < curOffset {
					continue
				}

				err = committedOffsets.CompareAndSwap(ctx, key, curOffset, offset, true)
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