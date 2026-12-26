package main

import (
	"log"
	"errors"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	n.Handle("send", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	n.Handle("commit_offsets", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	n.Handle("list_committed_offsets", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}