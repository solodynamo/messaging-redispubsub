package models

import "time"

// Message represents a chat message
type Message struct {
	ID        string    `json:"id" dynamodbav:"id"`
	ChannelID string    `json:"channel_id" dynamodbav:"channel_id"`
	SenderID  string    `json:"sender_id" dynamodbav:"sender_id"`
	Content   string    `json:"content" dynamodbav:"content"`
	Timestamp time.Time `json:"timestamp" dynamodbav:"timestamp"`
}

// EventType represents the type of real-time event
type EventType string

const (
	EventTypeMessage     EventType = "message"
	EventTypeTypingStart EventType = "typing_start"
	EventTypeTypingEnd   EventType = "typing_end"
)

// Event represents a real-time event sent via pub/sub
type Event struct {
	Type      EventType `json:"type"`
	ChannelID string    `json:"channel_id"`
	SenderID  string    `json:"sender_id"`
	Payload   any       `json:"payload,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// SendMessageRequest represents the request body for sending a message
type SendMessageRequest struct {
	ChannelID string `json:"channel_id"`
	SenderID  string `json:"sender_id"`
	Content   string `json:"content"`
}

// TypingEventRequest represents the request body for typing events
type TypingEventRequest struct {
	ChannelID string `json:"channel_id"`
	SenderID  string `json:"sender_id"`
	IsTyping  bool   `json:"is_typing"`
}
