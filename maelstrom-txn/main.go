package main

import (
	"log"
	"sync"
	"errors"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

// Receives transactions from the channel
// Each message is a 
func applyTxns(node Node, ch chan WriteTxns) {
	kv := node.kv
	kvMtx := node.kvMtx
	
	for wTxns := range ch {
		for _, txn := range wTxns.Txns {
				key := int(txn[1].(float64))
				val := int(txn[2].(float64))

				kvMtx.Lock()
				kv[key] = val
				kvMtx.Unlock()
			}
	}
}

type Node struct {
	n *maelstrom.Node
	kv map[int]int
	kvMtx *sync.Mutex
}

func main() {
	n := maelstrom.NewNode()
	kv := make(map[int]int)
	var kvMtx sync.Mutex

	node := Node {
		n,
		kv,
		&kvMtx,
	}

	ch := make(chan WriteTxns)

	go applyTxns(node, ch)

	n.Handle("txn", func(msg maelstrom.Message) error {
		var body TxnBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		txns := body.Txns

		var wTxns WriteTxns

		for _, txn := range txns {

			rw := string(txn[0].(string))
			key := int(txn[1].(float64))

			switch rw {
			case "r":
				kvMtx.Lock()
				val, ok := kv[key]
				kvMtx.Unlock()
				
				if ok {
					txn[2] = val
				}
			case "w":
				wTxns.Txns = append(wTxns.Txns, txn)
			default:
				return errors.New("Invalid transaction")
			}
		}

		if len(wTxns.Txns) > 0 {
			ch <- wTxns
		}

		ack := TxnOk {
			Type: "txn_ok",
			Txns: txns,
		}

		return n.Reply(msg, ack)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}