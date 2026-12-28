package main

import (
	"log"
	"errors"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	n.Handle("txn", func(msg maelstrom.Message) error {
		return errors.New("Not Implemented")
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}