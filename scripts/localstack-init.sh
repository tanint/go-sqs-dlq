#!/bin/bash

echo "========================================="
echo "Initializing LocalStack SQS Queues"
echo "========================================="

# Wait for LocalStack to be ready
sleep 2

# Set AWS configuration for LocalStack
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=ap-southeast-1
ENDPOINT_URL=http://localhost:4566

echo "Creating Dead Letter Queue (orders-dlq)..."
awslocal sqs create-queue \
    --queue-name orders-dlq \
    --region ap-southeast-1

# Get DLQ ARN
DLQ_URL=$(awslocal sqs get-queue-url --queue-name orders-dlq --query 'QueueUrl' --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes \
    --queue-url "$DLQ_URL" \
    --attribute-names QueueArn \
    --query 'Attributes.QueueArn' \
    --output text)

echo "DLQ Created: $DLQ_URL"
echo "DLQ ARN: $DLQ_ARN"

# Create Main Queue with DLQ redrive policy
echo ""
echo "Creating Main Queue (orders-queue) with DLQ redrive policy..."
awslocal sqs create-queue \
    --queue-name orders-queue \
    --attributes '{
        "RedrivePolicy": "{\"deadLetterTargetArn\":\"'"$DLQ_ARN"'\",\"maxReceiveCount\":\"3\"}",
        "VisibilityTimeout": "30",
        "MessageRetentionPeriod": "345600",
        "ReceiveMessageWaitTimeSeconds": "10"
    }' \
    --region ap-southeast-1

MAIN_QUEUE_URL=$(awslocal sqs get-queue-url --queue-name orders-queue --query 'QueueUrl' --output text)
echo "Main Queue Created: $MAIN_QUEUE_URL"

echo ""
echo "========================================="
echo "Queue Configuration Summary"
echo "========================================="
echo "Main Queue: orders-queue"
echo "  - URL: $MAIN_QUEUE_URL"
echo "  - Max Receive Count: 3"
echo "  - Visibility Timeout: 30 seconds"
echo "  - Long Polling: 10 seconds"
echo ""
echo "Dead Letter Queue: orders-dlq"
echo "  - URL: $DLQ_URL"
echo "  - ARN: $DLQ_ARN"
echo ""
echo "========================================="
echo "LocalStack SQS initialization completed!"
echo "========================================="
