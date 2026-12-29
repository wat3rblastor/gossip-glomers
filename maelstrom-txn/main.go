package main

import (
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type Node struct {
	N *maelstrom.Node
	Kv map[int]int
	KvMtx *sync.Mutex
	
	Ch chan WriteTxns
}

func main() {
	n := maelstrom.NewNode()

	kv := make(map[int]int)
	var kvMtx sync.Mutex

	ch := make(chan WriteTxns)

	node := Node {
		n,
		kv,
		&kvMtx,
		ch,
	}

	go applyTxns(node, ch)

	n.Handle("txn", func(msg maelstrom.Message) error {
		return handleTxns(node, msg)
	})

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		return handleBroadcast(node, msg)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}