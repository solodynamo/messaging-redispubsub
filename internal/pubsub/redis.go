package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/example/redis-pubsub/internal/models"
	"github.com/redis/go-redis/v9"
)

// RedisPubSub handles Redis pub/sub operations
type RedisPubSub struct {
	client      *redis.Client
	subscribers map[string][]chan models.Event
	mu          sync.RWMutex
}

// NewRedisPubSub creates a new RedisPubSub instance
func NewRedisPubSub(addr string) *RedisPubSub {
	client := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	return &RedisPubSub{
		client:      client,
		subscribers: make(map[string][]chan models.Event),
	}
}

// Ping checks the Redis connection
func (r *RedisPubSub) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Publish publishes an event to a channel
func (r *RedisPubSub) Publish(ctx context.Context, event models.Event) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	channelName := fmt.Sprintf("channel:%s", event.ChannelID)
	return r.client.Publish(ctx, channelName, data).Err()
}

// Subscribe subscribes to a channel and returns events
// This uses Redis BLPOP for long polling - events are pushed to a list
func (r *RedisPubSub) Subscribe(ctx context.Context, channelID string) <-chan models.Event {
	eventChan := make(chan models.Event, 10)

	r.mu.Lock()
	r.subscribers[channelID] = append(r.subscribers[channelID], eventChan)
	r.mu.Unlock()

	return eventChan
}

// Unsubscribe removes a subscriber from a channel
func (r *RedisPubSub) Unsubscribe(channelID string, eventChan <-chan models.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()

	subs := r.subscribers[channelID]
	for i, ch := range subs {
		if ch == eventChan {
			r.subscribers[channelID] = append(subs[:i], subs[i+1:]...)
			close(ch)
			break
		}
	}
}

// StartSubscriber starts the Redis subscriber that listens for events
// and distributes them to local subscribers
func (r *RedisPubSub) StartSubscriber(ctx context.Context, channelID string) {
	channelName := fmt.Sprintf("channel:%s", channelID)
	pubsub := r.client.Subscribe(ctx, channelName)

	go func() {
		defer pubsub.Close()

		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-pubsub.Channel():
				var event models.Event
				if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
					continue
				}

				r.mu.RLock()
				subs := r.subscribers[channelID]
				for _, ch := range subs {
					select {
					case ch <- event:
					default:
						// Channel full, skip
					}
				}
				r.mu.RUnlock()
			}
		}
	}()
}

// WaitForEvent waits for an event using Redis BLPOP (blocking read)
// This is ideal for long polling
func (r *RedisPubSub) WaitForEvent(ctx context.Context, channelID, clientID string, timeout time.Duration) (*models.Event, error) {
	listKey := fmt.Sprintf("events:%s:%s", channelID, clientID)

	result, err := r.client.BLPop(ctx, timeout, listKey).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil // Timeout, no event
		}
		return nil, err
	}

	if len(result) < 2 {
		return nil, nil
	}

	var event models.Event
	if err := json.Unmarshal([]byte(result[1]), &event); err != nil {
		return nil, err
	}

	return &event, nil
}

// PushEventToClient pushes an event to a specific client's queue
func (r *RedisPubSub) PushEventToClient(ctx context.Context, channelID, clientID string, event models.Event) error {
	listKey := fmt.Sprintf("events:%s:%s", channelID, clientID)

	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// Push to the list and set expiration
	pipe := r.client.Pipeline()
	pipe.RPush(ctx, listKey, data)
	pipe.Expire(ctx, listKey, 5*time.Minute)
	_, err = pipe.Exec(ctx)

	return err
}

// RegisterClient registers a client for receiving events
func (r *RedisPubSub) RegisterClient(ctx context.Context, channelID, clientID string) error {
	key := fmt.Sprintf("clients:%s", channelID)
	return r.client.SAdd(ctx, key, clientID).Err()
}

// GetClients gets all registered clients for a channel
func (r *RedisPubSub) GetClients(ctx context.Context, channelID string) ([]string, error) {
	key := fmt.Sprintf("clients:%s", channelID)
	return r.client.SMembers(ctx, key).Result()
}

// BroadcastToClients broadcasts an event to all clients in a channel
func (r *RedisPubSub) BroadcastToClients(ctx context.Context, channelID string, event models.Event, excludeClient string) error {
	clients, err := r.GetClients(ctx, channelID)
	if err != nil {
		return err
	}

	for _, clientID := range clients {
		if clientID != excludeClient {
			if err := r.PushEventToClient(ctx, channelID, clientID, event); err != nil {
				// Log error but continue with other clients
				continue
			}
		}
	}

	return nil
}

// Close closes the Redis connection
func (r *RedisPubSub) Close() error {
	return r.client.Close()
}
