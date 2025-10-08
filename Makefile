.PHONY: help setup start stop restart logs clean build run-api run-consumer run-dlq-monitor test

# Default target
help:
	@echo "Available commands:"
	@echo "  make setup           - Setup project dependencies"
	@echo "  make start           - Start LocalStack"
	@echo "  make stop            - Stop LocalStack"
	@echo "  make restart         - Restart LocalStack"
	@echo "  make logs            - View LocalStack logs"
	@echo "  make clean           - Clean up containers and volumes"
	@echo "  make build           - Build all applications"
	@echo "  make run-api         - Run API server"
	@echo "  make run-consumer    - Run SQS consumer"
	@echo "  make run-dlq-monitor - Run DLQ monitor"
	@echo "  make test            - Run tests"
	@echo "  make queue-status    - Check queue status"

# Setup project
setup:
	@echo "Installing dependencies..."
	go mod download
	go mod tidy
	@echo "Setting execute permission for init script..."
	chmod +x scripts/localstack-init.sh

# Start LocalStack
start:
	@echo "Starting LocalStack..."
	docker-compose up -d
	@echo "Waiting for LocalStack to be ready..."
	@sleep 5
	@echo "LocalStack is ready!"

# Stop LocalStack
stop:
	@echo "Stopping LocalStack..."
	docker-compose down

# Restart LocalStack
restart: stop start

# View logs
logs:
	docker-compose logs -f localstack

# Clean up
clean:
	@echo "Cleaning up..."
	docker-compose down -v
	rm -rf localstack-data

# Build all applications
build:
	@echo "Building API server..."
	go build -o bin/api cmd/api/main.go
	@echo "Building consumer..."
	go build -o bin/consumer cmd/consumer/main.go
	@echo "Building DLQ monitor..."
	go build -o bin/dlq-monitor cmd/dlq-monitor/main.go
	@echo "Build completed!"

# Run API server
run-api:
	@echo "Starting API server..."
	go run cmd/api/main.go

# Run consumer
run-consumer:
	@echo "Starting SQS consumer..."
	go run cmd/consumer/main.go

# Run DLQ monitor
run-dlq-monitor:
	@echo "Starting DLQ monitor..."
	go run cmd/dlq-monitor/main.go

# Run tests
test:
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

# Check queue status using AWS CLI
queue-status:
	@echo "Checking queue attributes..."
	@echo ""
	@echo "=== Main Queue (orders-queue) ==="
	@aws --endpoint-url=http://localhost:4566 sqs get-queue-attributes \
		--queue-url http://localhost:4566/000000000000/orders-queue \
		--attribute-names All \
		--region ap-southeast-1 || true
	@echo ""
	@echo "=== Dead Letter Queue (orders-dlq) ==="
	@aws --endpoint-url=http://localhost:4566 sqs get-queue-attributes \
		--queue-url http://localhost:4566/000000000000/orders-dlq \
		--attribute-names All \
		--region ap-southeast-1 || true
