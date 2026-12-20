package main

import (
	"encoding/json"
	"log"
	"errors"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		return errors.New("Not implemented")
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		return errors.New("Not implemented")
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		return errors.New("Not implemented")
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}