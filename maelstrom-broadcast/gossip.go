package main

import (
	"sync"
	"slices"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func createNeighborBroadcastBody(nodeMsgs, neighborMsgs []int, nodeMtx, neighborMtx *sync.Mutex) NeighborBroadcastBody {
	var body NeighborBroadcastBody

	var bodyMsgs []int

	nodeMtx.Lock()
	for _, msg := range nodeMsgs {
		neighborMtx.Lock()
		if (slices.Contains(neighborMsgs, msg)) {
			continue
		}

		bodyMsgs = append(bodyMsgs, msg)
		neighborMtx.Unlock()
	}
	nodeMtx.Unlock()

	body.Type = "neighbor_broadcast"
	body.Messages = bodyMsgs

	return body
}

func neighborBroadcastHandler(msg maelstrom.Message, neighborMtx *sync.Mutex, neighborMsgs []int) error {
	// Unmarshall message
	var neighborOk NeighborBroadcastOk
	if err := json.Unmarshal(msg.Body, &neighborOk); err != nil {
		return err
	}

	// Update neighbor state
	neighborMtx.Lock()
	for _, msg := range neighborOk.AddedMessages {
		neighborMsgs = append(neighborMsgs, msg)
	}

	neighborMtx.Unlock()

	return nil
}