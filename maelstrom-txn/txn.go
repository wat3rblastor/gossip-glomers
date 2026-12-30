package main

import (
	"errors"
	"encoding/json"
	"math/rand/v2"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

// Receives transactions from the channel
// Each message is a 
func applyTxns(node Node, ch chan WriteTxns) {
	kv := node.Kv
	kvMtx := node.KvMtx
	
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

func handleTxns(node Node, msg maelstrom.Message) error {
		n := node.N
		kv := node.Kv
		kvMtx := node.KvMtx
		ch := node.Ch

		var body TxnBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		txns := body.Txns

		var wTxns WriteTxns

		// Test aborting 5% of transactions
		if rand.IntN(100) < 5 {
			return n.Reply(
				msg,
				map[string]any{
					"type": "error",
					"code": maelstrom.TxnConflict,
					"text": "txn abort",
				},
			)
		}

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

			id := n.ID()
			nodeIDs := n.NodeIDs()
			for _, nodeID := range nodeIDs {
				if id == nodeID {
					continue
				}

				broadcastBody := BroadcastBody{
					Type: "broadcast",
					WTxns: wTxns,
				}
				n.RPC(nodeID, broadcastBody, func(msg maelstrom.Message) error {
					return nil
				})
			}
		}

		ack := TxnOk {
			Type: "txn_ok",
			Txns: txns,
		}

		return n.Reply(msg, ack)
	}

func handleBroadcast(node Node, msg maelstrom.Message) error {
	n := node.N
	ch := node.Ch

	var body BroadcastBody
	if err := json.Unmarshal(msg.Body, &body); err != nil {
		return err
	}

	wTxns := body.WTxns
	ch <- wTxns

	ack := BroadcastOk{
		Type: "broadcast_ok",
	}

	return n.Reply(msg, ack)
}