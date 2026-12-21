package main

import (
	"sync"
	"slices"
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func createNeighborBroadcastBody(nodeMsgs []int, neighborMsgs map[string][]int, neighborID string, neighborMtx *sync.Mutex) NeighborBroadcastBody {
	var body NeighborBroadcastBody

	var bodyMsgs []int

	for _, msg := range nodeMsgs {
		neighborMtx.Lock()
		if (slices.Contains(neighborMsgs[neighborID], msg)) {
			neighborMtx.Unlock()
			continue
		}

		bodyMsgs = append(bodyMsgs, msg)
		neighborMtx.Unlock()
	}
	
	body.Type = "neighbor_broadcast"
	body.Messages = bodyMsgs

	return body
}

func neighborBroadcastHandler(msg maelstrom.Message, neighborMtx *sync.Mutex, neighborMsgs map[string][]int, neighborID string, sentMsgs []int) error {
	// Unmarshall message
	var neighborOk NeighborBroadcastOk
	if err := json.Unmarshal(msg.Body, &neighborOk); err != nil {
		return err
	}

	// Update neighbor state
	neighborMtx.Lock()
	neighborMsgs[neighborID] = append(neighborMsgs[neighborID], sentMsgs...)
	neighborMtx.Unlock()

	return nil
}