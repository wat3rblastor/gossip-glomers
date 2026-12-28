package main

import (
	"log"
	"sync"
	"errors"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type TxnBody struct {
	Type string `json:"type"`
	Txn [][]any `json:"txn"`
}

type TxnOk struct {
	Type string `json:"type"`
	Txn [][]any `json:"txn"`
}

func main() {
	n := maelstrom.NewNode()

	var kvMtx sync.Mutex
	kv := make(map[int]int)
	

	n.Handle("txn", func(msg maelstrom.Message) error {
		var body TxnBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		txn := body.Txn

		for _, t := range txn {

			rw := string(t[0].(string))
			key := int(t[1].(float64))

			switch rw {
			case "r":
				kvMtx.Lock()
				val, ok := kv[key]
				kvMtx.Unlock()
				
				if ok {
					t[2] = val
				}
			case "w":
				val := int(t[2].(float64))

				kvMtx.Lock()
				kv[key] = val
				kvMtx.Unlock()
			default:
				return errors.New("Invalid transaction")
			}
		}

		ack := TxnOk {
			Type: "txn_ok",
			Txn: txn,
		}

		return n.Reply(msg, ack)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}