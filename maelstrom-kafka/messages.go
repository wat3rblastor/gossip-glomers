package main

type SendBody struct {
	Type string `json:"type"`
	Key string `json:"key"`
	Msg int `json:"msg"`
}

type SendOk struct {
	Type string `json:"type"`
	Offset int `json:"offset"`
}

type PollBody struct {
	Type string `json:"type"`
	Offsets map[string]int `json:"offsets"`
}

type PollOk struct {
	Type string `json:"type"`
	Msgs map[string][][]int `json:"msgs"`
}

type CommitOffsetsBody struct {
	Type string `json:"type"`
	Offsets map[string]int `json:"offsets"`
}

type CommitOffsetsOk struct {
	Type string `json:"type"`
}

type ListCommittedOffsetsBody struct {
	Type string `json:"type"`
	Keys []string `json:"keys"`
}

type ListCommittedOffsetsOk struct {
	Type string `json:"type"`
	Offsets map[string]int `json:"offsets"`
}