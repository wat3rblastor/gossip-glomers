package main

type TxnBody struct {
	Type string `json:"type"`
	Txns [][]any `json:"txn"`
}

type TxnOk struct {
	Type string `json:"type"`
	Txns [][]any `json:"txn"`
}

type WriteTxns struct {
	Txns [][]any `json:"txn"`
}

type BroadcastBody struct {
	Type string `json:"type"`
	WTxns WriteTxns `json:"wtxn"`
}

type BroadcastOk struct {
	Type string `json:"type"`
}