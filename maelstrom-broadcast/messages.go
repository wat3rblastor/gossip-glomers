package main

type BroadcastBody struct {
	Type string `json:"type"`
	Message int `json:"message"`
}

type BroadcastOk struct {
	Type string `json:"type"`
}

type ReadBody struct {
	Type string `json:"type"`
}

type ReadOk struct {
	Type string `json:"type"`
	Messages []int `json:"messages"`
}

type TopologyBody struct {
	Type string `json:"type"`
	Topology map[string][]string `json:"topology"`
}

type TopologyOk struct {
	Type string `json:"type"`
}

type NeighborBroadcastBody struct {
	Type string `json:"type"`
	Messages []int `json:"messages"`
}

type NeighborBroadcastOk struct {
	Type string `json:"type"`
}

type NeighborMsg struct {
	Body NeighborBroadcastBody
	NeighborID string
}