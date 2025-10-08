# Go SQS & DLQ POC

Production-grade proof of concept for AWS SQS with Dead Letter Queue (DLQ) using LocalStack.

## 🎯 Overview

This project demonstrates a complete **Order Processing System** using:
- **AWS SQS** for message queueing
- **Dead Letter Queue (DLQ)** for failed message handling
- **LocalStack** for local AWS simulation
- **Clean Architecture** with separation of concerns
- **Production-grade** practices and patterns

## 🏗️ Architecture

```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│             │  HTTP   │              │  Send   │             │
│  API Client ├────────►│  API Server  ├────────►│ Main Queue  │
│             │         │              │ Message │ (orders-q)  │
└─────────────┘         └──────────────┘         └──────┬──────┘
                                                         │
                                                    Consume
                                                         │
                                                         ▼
                                                  ┌─────────────┐
                                                  │             │
                                                  │  Consumer   │
                                      ┌──────────►│  (Worker)   │
                                      │           │             │
                                      │           └──────┬──────┘
                                      │                  │
                                      │             Process
                                      │                  │
                                  Retry (3x)             │
                                  Failed          ┌──────▼──────┐
                                      │           │             │
                                      └───────────┤  Success /  │
                                                  │    Fail     │
                                                  └──────┬──────┘
                                                         │
                                                    Fail (3x)
                                                         │
                                                         ▼
                                                  ┌─────────────┐
                                                  │     DLQ     │
                                  ┌──────────────┤  Monitor    │
                                  │               │             │
                                  │               └─────────────┘
                          Monitor & Alert
```

## 📁 Project Structure

```
go-sqs-dlq/
├── cmd/
│   ├── api/            # REST API server
│   ├── consumer/       # SQS message consumer
│   └── dlq-monitor/    # DLQ monitoring service
├── internal/
│   ├── config/         # Configuration management
│   ├── domain/         # Business entities & errors
│   ├── handler/        # HTTP request handlers
│   ├── queue/          # SQS client, producer, consumer, DLQ
│   └── service/        # Business logic
├── pkg/
│   └── logger/         # Structured logging (Zap)
├── scripts/
│   └── localstack-init.sh  # SQS queue initialization
├── docker-compose.yml  # LocalStack setup
├── Makefile           # Common commands
└── .env.example       # Environment variables template
```

## 🚀 Getting Started

### Prerequisites

- Go 1.21+
- Docker & Docker Compose
- Make (optional, but recommended)
- AWS CLI (optional, for queue inspection)

### Installation

1. **Clone and setup:**
```bash
cd go-sqs-dlq
cp .env.example .env
make setup
```

2. **Start LocalStack:**
```bash
make start
```

This will:
- Start LocalStack container
- Automatically create SQS queues:
  - `orders-queue` (main queue)
  - `orders-dlq` (dead letter queue)
- Configure redrive policy (3 retries)

3. **Verify queues are created:**
```bash
make queue-status
```

### Running the Application

Open **3 terminals** and run each component:

**Terminal 1 - API Server:**
```bash
make run-api
# or: go run cmd/api/main.go
```
Server will start on `http://localhost:8080`

**Terminal 2 - Consumer:**
```bash
make run-consumer
# or: go run cmd/consumer/main.go
```
Starts 3 workers consuming from SQS

**Terminal 3 - DLQ Monitor:**
```bash
make run-dlq-monitor
# or: go run cmd/dlq-monitor/main.go
```
Monitors DLQ every 30 seconds

## 📝 API Usage

### Create Single Order

```bash
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "CUST-001",
    "total_amount": 150.50,
    "items": [
      {
        "product_id": "PROD-001",
        "quantity": 2,
        "price": 75.25
      }
    ]
  }'
```

**Response:**
```json
{
  "success": true,
  "data": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "customer_id": "CUST-001",
    "total_amount": 150.50,
    "status": "pending",
    "created_at": "2025-10-08T21:30:00Z",
    ...
  },
  "message": "Order created and queued for processing"
}
```

### Create Order that will FAIL (for DLQ testing)

Orders will fail and go to DLQ if:
1. Customer ID ends with `0` (e.g., `CUST-100`)
2. Total amount is exactly `666.00`

```bash
# This will fail and go to DLQ after 3 retries
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "CUST-100",
    "total_amount": 100.00,
    "items": [{"product_id": "PROD-001", "quantity": 1, "price": 100.00}]
  }'
```

### Create Batch Orders

```bash
curl -X POST http://localhost:8080/api/v1/orders/batch \
  -H "Content-Type: application/json" \
  -d '[
    {
      "customer_id": "CUST-001",
      "total_amount": 50.00,
      "items": [{"product_id": "PROD-001", "quantity": 1, "price": 50.00}]
    },
    {
      "customer_id": "CUST-100",
      "total_amount": 666.00,
      "items": [{"product_id": "PROD-002", "quantity": 1, "price": 666.00}]
    }
  ]'
```

### Health Check

```bash
curl http://localhost:8080/health
```

## 🧪 Testing DLQ Functionality

### Test Flow:

1. **Create a failing order:**
```bash
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "CUST-100",
    "total_amount": 100.00,
    "items": [{"product_id": "PROD-001", "quantity": 1, "price": 100.00}]
  }'
```

2. **Watch consumer logs:**
You'll see the consumer try to process the order 3 times:
```
Receive count: 1 - Processing failed
Receive count: 2 - Processing failed
Receive count: 3 - Processing failed
Message sent to DLQ
```

3. **Watch DLQ monitor logs:**
After ~30 seconds, the monitor will detect and analyze the failed message:
```
Messages found in DLQ, count: 1
Analyzing DLQ message: order_id=xxx, customer_id=CUST-100
```

4. **Inspect queue status:**
```bash
make queue-status
```

## 🔧 Configuration

Edit [.env](.env) file:

```bash
# Application
APP_ENV=development
APP_PORT=8080
LOG_LEVEL=info

# AWS LocalStack
AWS_REGION=ap-southeast-1
AWS_ENDPOINT=http://localhost:4566
AWS_ACCESS_KEY_ID=test
AWS_SECRET_ACCESS_KEY=test

# SQS
SQS_QUEUE_URL=http://localhost:4566/000000000000/orders-queue
SQS_DLQ_URL=http://localhost:4566/000000000000/orders-dlq
SQS_MAX_MESSAGES=10
SQS_WAIT_TIME_SECONDS=10      # Long polling
SQS_VISIBILITY_TIMEOUT=30     # Seconds

# Consumer
CONSUMER_WORKERS=3              # Number of concurrent workers
CONSUMER_POLL_INTERVAL=5s

# DLQ Monitor
DLQ_MONITOR_INTERVAL=30s
DLQ_MONITOR_AUTO_REPROCESS=false
```

## 🎯 Best Practices Implemented

### 1. **Queue Configuration**
- ✅ **Long Polling** (10s) - Reduces empty receives and costs
- ✅ **Visibility Timeout** (30s) - Prevents duplicate processing
- ✅ **Dead Letter Queue** - Automatic failed message handling
- ✅ **Redrive Policy** - 3 retries before DLQ
- ✅ **Message Attributes** - Metadata for filtering/routing

### 2. **Consumer Pattern**
- ✅ **Multiple Workers** - Concurrent message processing
- ✅ **Graceful Shutdown** - Clean termination on signals
- ✅ **Context Propagation** - Proper cancellation
- ✅ **Error Handling** - Retry with exponential backoff
- ✅ **Message Deletion** - Only after successful processing

### 3. **Code Quality**
- ✅ **Clean Architecture** - Layered separation
- ✅ **Dependency Injection** - Testable components
- ✅ **Structured Logging** - Zap with context
- ✅ **Configuration Management** - Environment-based
- ✅ **Validation** - Request/domain validation
- ✅ **Error Types** - Custom domain errors

### 4. **Production Readiness**
- ✅ **Health Checks** - `/health` and `/ready` endpoints
- ✅ **Graceful Shutdown** - HTTP server and consumers
- ✅ **CORS Support** - Cross-origin requests
- ✅ **Request Logging** - HTTP request/response logs
- ✅ **Panic Recovery** - Middleware protection
- ✅ **Timeouts** - HTTP read/write/idle timeouts

## 📊 Monitoring & Operations

### View Queue Attributes
```bash
aws --endpoint-url=http://localhost:4566 sqs get-queue-attributes \
  --queue-url http://localhost:4566/000000000000/orders-queue \
  --attribute-names All \
  --region ap-southeast-1
```

### Manually Send Test Message
```bash
aws --endpoint-url=http://localhost:4566 sqs send-message \
  --queue-url http://localhost:4566/000000000000/orders-queue \
  --message-body '{"id":"test","customer_id":"CUST-999","total_amount":99.99}' \
  --region ap-southeast-1
```

### Purge DLQ (Development only!)
```bash
aws --endpoint-url=http://localhost:4566 sqs purge-queue \
  --queue-url http://localhost:4566/000000000000/orders-dlq \
  --region ap-southeast-1
```

## 🛠️ Makefile Commands

```bash
make help              # Show all commands
make setup             # Install dependencies
make start             # Start LocalStack
make stop              # Stop LocalStack
make restart           # Restart LocalStack
make logs              # View LocalStack logs
make clean             # Remove all containers & volumes
make build             # Build all binaries
make run-api           # Run API server
make run-consumer      # Run consumer
make run-dlq-monitor   # Run DLQ monitor
make queue-status      # Check queue status
```

## 🔍 Understanding the Flow

### Happy Path:
1. Client sends order via POST `/api/v1/orders`
2. API validates and sends message to `orders-queue`
3. Consumer receives message
4. Order processed successfully
5. Message deleted from queue
6. Order marked as completed

### Failure Path (DLQ):
1. Client sends order with `customer_id` ending in `0`
2. API sends message to `orders-queue`
3. Consumer receives and processes → **Fails**
4. Message returns to queue (visibility timeout)
5. Consumer retries → **Fails again** (Receive count: 2)
6. Consumer retries → **Fails again** (Receive count: 3)
7. SQS automatically moves message to `orders-dlq`
8. DLQ Monitor detects and logs failed message
9. (Optional) Manual intervention or auto-reprocess

## 🚧 Production Considerations

For production deployment, consider:

1. **Replace LocalStack** with real AWS SQS
2. **Add Database** for order persistence
3. **Implement Circuit Breaker** for external calls
4. **Add Metrics** (Prometheus/CloudWatch)
5. **Implement Tracing** (OpenTelemetry/X-Ray)
6. **Add Authentication** (JWT/OAuth)
7. **Use FIFO Queues** if order matters
8. **Implement Idempotency** with message deduplication
9. **Add Rate Limiting** on API
10. **Setup Alerting** for DLQ messages

## 📚 Technologies Used

- **[Gin](https://github.com/gin-gonic/gin)** - HTTP framework
- **[AWS SDK v2](https://github.com/aws/aws-sdk-go-v2)** - SQS client
- **[Viper](https://github.com/spf13/viper)** - Configuration
- **[Zap](https://github.com/uber-go/zap)** - Structured logging
- **[UUID](https://github.com/google/uuid)** - Unique IDs
- **[LocalStack](https://localstack.cloud/)** - AWS simulation

## 📖 Learning Resources

- [AWS SQS Best Practices](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-best-practices.html)
- [Dead Letter Queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [LocalStack Documentation](https://docs.localstack.cloud/user-guide/aws/sqs/)

## 📝 License

This is a POC project for educational purposes.

---

**Happy Coding!** 🚀
