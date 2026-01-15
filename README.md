![Redis PubSub](https://github.com/user-attachments/assets/424b5e9b-6926-4405-88b8-c655011eebb6)

# Redis PubSub

A Go server using Redis for pub/sub messaging and DynamoDB for storage.

## Prerequisites

- Go 1.23+
- Podman and Podman Compose

## Running

1. Start Redis and DynamoDB Local:
   ```
   podman-compose up -d
   ```

2. Build and run the server:
   ```
   make run
   ```

## Stopping

```
podman-compose down
```
