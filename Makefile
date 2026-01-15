.PHONY: build run deps docker-up docker-down clean

# Build the server
build:
	go build -o bin/server .

# Run the server
run: build
	./bin/server

# Install dependencies
deps:
	go mod tidy

# Start Redis and DynamoDB Local
docker-up:
	docker-compose up -d

# Stop Redis and DynamoDB Local
docker-down:
	docker-compose down

# Clean build artifacts
clean:
	rm -rf bin/

# Start everything (docker + server)
start: docker-up
	@echo "Waiting for services to start..."
	@sleep 3
	./bin/server

# Development mode - rebuild and run
dev: build
	REDIS_ADDR=localhost:6379 DYNAMO_ENDPOINT=http://localhost:8000 ./bin/server
