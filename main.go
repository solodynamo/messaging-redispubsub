package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/redis-pubsub/internal/handlers"
	"github.com/example/redis-pubsub/internal/pubsub"
	"github.com/example/redis-pubsub/internal/repository"
)

func main() {
	// Configuration
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	dynamoEndpoint := getEnv("DYNAMO_ENDPOINT", "http://localhost:8000")
	serverAddr := getEnv("SERVER_ADDR", ":8080")

	log.Printf("Starting server...")
	log.Printf("Redis: %s", redisAddr)
	log.Printf("DynamoDB: %s", dynamoEndpoint)

	// Initialize Redis pub/sub
	ps := pubsub.NewRedisPubSub(redisAddr)
	ctx := context.Background()

	if err := ps.Ping(ctx); err != nil {
		log.Printf("Warning: Redis connection failed: %v", err)
	} else {
		log.Println("Redis connected successfully")
	}

	// Initialize DynamoDB repository
	repo, err := repository.NewMessageRepository(dynamoEndpoint)
	if err != nil {
		log.Fatalf("Failed to initialize DynamoDB: %v", err)
	}

	// Create table if not exists
	if err := repo.CreateTable(ctx); err != nil {
		log.Printf("Warning: Failed to create table: %v", err)
	} else {
		log.Println("DynamoDB table ready")
	}

	// Initialize handlers
	h := handlers.NewHandler(repo, ps)

	// Setup routes
	mux := http.NewServeMux()

	// API routes
	mux.HandleFunc("POST /api/messages", h.SendMessage)
	mux.HandleFunc("GET /api/messages", h.GetMessages)
	mux.HandleFunc("POST /api/typing", h.TypingEvent)
	mux.HandleFunc("POST /api/register", h.RegisterClient)
	mux.HandleFunc("GET /api/poll", h.Poll)

	// Serve static files for clients
	mux.Handle("/client1/", http.StripPrefix("/client1/", http.FileServer(http.Dir("web/client1"))))
	mux.Handle("/client2/", http.StripPrefix("/client2/", http.FileServer(http.Dir("web/client2"))))

	// Health check
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Apply CORS middleware
	handler := handlers.CORSMiddleware(mux)

	// Create server
	server := &http.Server{
		Addr:         serverAddr,
		Handler:      handler,
		ReadTimeout:  60 * time.Second,
		WriteTimeout: 60 * time.Second,
	}

	// Start server in goroutine
	go func() {
		log.Printf("Server listening on %s", serverAddr)
		log.Printf("Client 1: http://localhost%s/client1/", serverAddr)
		log.Printf("Client 2: http://localhost%s/client2/", serverAddr)
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Server shutdown error: %v", err)
	}

	ps.Close()
	log.Println("Server stopped")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
