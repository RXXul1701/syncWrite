package models

import "time"

type Operation struct {
	Type      string `json:"type"` // "insert" or "delete"
	Position  int    `json:"position"`
	Text      string `json:"text"`
	Length    int    `json:"length"`
}

type Message struct {
	Type       string    `json:"type"` // "join", "operation", "state"
	DocumentID string    `json:"documentId,omitempty"`
	Content    string    `json:"content,omitempty"`
	Operation  Operation `json:"operation,omitempty"`
	Version    int64     `json:"version,omitempty"`
	ClientID   string    `json:"clientId,omitempty"`
}

type OperationEvent struct {
	DocumentID string    `json:"documentId"`
	Operation  Operation `json:"operation"`
	Version    int64     `json:"version"`
	ClientID   string    `json:"clientId"`
	Timestamp  time.Time `json:"timestamp"`
}
