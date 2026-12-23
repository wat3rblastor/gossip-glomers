package main

import (
	"log"
	"errors"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	n.Handle("add", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}