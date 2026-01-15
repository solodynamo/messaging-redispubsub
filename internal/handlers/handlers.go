package handlers

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/example/redis-pubsub/internal/models"
	"github.com/example/redis-pubsub/internal/pubsub"
	"github.com/example/redis-pubsub/internal/repository"
)

// Handler contains all HTTP handlers
type Handler struct {
	repo   *repository.MessageRepository
	pubsub *pubsub.RedisPubSub
}

// NewHandler creates a new Handler
func NewHandler(repo *repository.MessageRepository, ps *pubsub.RedisPubSub) *Handler {
	return &Handler{
		repo:   repo,
		pubsub: ps,
	}
}

// SendMessage handles POST /api/messages
func (h *Handler) SendMessage(w http.ResponseWriter, r *http.Request) {
	var req models.SendMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.ChannelID == "" || req.SenderID == "" || req.Content == "" {
		http.Error(w, "Missing required fields", http.StatusBadRequest)
		return
	}

	// Save message to DynamoDB
	msg, err := h.repo.SaveMessage(r.Context(), req)
	if err != nil {
		log.Printf("Error saving message: %v", err)
		http.Error(w, "Failed to save message", http.StatusInternalServerError)
		return
	}

	// Create event and broadcast to other clients
	event := models.Event{
		Type:      models.EventTypeMessage,
		ChannelID: req.ChannelID,
		SenderID:  req.SenderID,
		Payload:   msg,
		Timestamp: time.Now().UTC(),
	}

	// Broadcast to all clients except sender
	if err := h.pubsub.BroadcastToClients(r.Context(), req.ChannelID, event, req.SenderID); err != nil {
		log.Printf("Error broadcasting message: %v", err)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(msg)
}

// GetMessages handles GET /api/messages?channel_id=xxx
func (h *Handler) GetMessages(w http.ResponseWriter, r *http.Request) {
	channelID := r.URL.Query().Get("channel_id")
	if channelID == "" {
		http.Error(w, "Missing channel_id", http.StatusBadRequest)
		return
	}

	messages, err := h.repo.GetMessages(r.Context(), channelID, 50)
	if err != nil {
		log.Printf("Error getting messages: %v", err)
		http.Error(w, "Failed to get messages", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(messages)
}

// TypingEvent handles POST /api/typing
func (h *Handler) TypingEvent(w http.ResponseWriter, r *http.Request) {
	var req models.TypingEventRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.ChannelID == "" || req.SenderID == "" {
		http.Error(w, "Missing required fields", http.StatusBadRequest)
		return
	}

	eventType := models.EventTypeTypingEnd
	if req.IsTyping {
		eventType = models.EventTypeTypingStart
	}

	event := models.Event{
		Type:      eventType,
		ChannelID: req.ChannelID,
		SenderID:  req.SenderID,
		Timestamp: time.Now().UTC(),
	}

	// Broadcast to all clients except sender
	if err := h.pubsub.BroadcastToClients(r.Context(), req.ChannelID, event, req.SenderID); err != nil {
		log.Printf("Error broadcasting typing event: %v", err)
		http.Error(w, "Failed to broadcast event", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// RegisterClient handles POST /api/register
func (h *Handler) RegisterClient(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChannelID string `json:"channel_id"`
		ClientID  string `json:"client_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.ChannelID == "" || req.ClientID == "" {
		http.Error(w, "Missing required fields", http.StatusBadRequest)
		return
	}

	if err := h.pubsub.RegisterClient(r.Context(), req.ChannelID, req.ClientID); err != nil {
		log.Printf("Error registering client: %v", err)
		http.Error(w, "Failed to register client", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "registered"})
}

// Poll handles GET /api/poll?channel_id=xxx&client_id=xxx
// This is the long polling endpoint using Redis BLPOP
func (h *Handler) Poll(w http.ResponseWriter, r *http.Request) {
	channelID := r.URL.Query().Get("channel_id")
	clientID := r.URL.Query().Get("client_id")

	if channelID == "" || clientID == "" {
		http.Error(w, "Missing channel_id or client_id", http.StatusBadRequest)
		return
	}

	// Set a timeout for the long poll (30 seconds)
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	// Wait for an event using Redis BLPOP
	event, err := h.pubsub.WaitForEvent(ctx, channelID, clientID, 25*time.Second)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded || ctx.Err() == context.Canceled {
			// Timeout - return empty response
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"events": []any{}})
			return
		}
		log.Printf("Error waiting for event: %v", err)
		http.Error(w, "Failed to poll events", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if event == nil {
		json.NewEncoder(w).Encode(map[string]any{"events": []any{}})
	} else {
		json.NewEncoder(w).Encode(map[string]any{"events": []any{event}})
	}
}

// CORS middleware
func CORSMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}
