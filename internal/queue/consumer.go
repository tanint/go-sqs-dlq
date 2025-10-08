package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/tanint/go-sqs-dlq/internal/domain"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

// MessageHandler is a function that processes a message
type MessageHandler func(ctx context.Context, order *domain.Order) error

// Consumer handles receiving and processing messages from SQS
type Consumer struct {
	client  *Client
	handler MessageHandler
}

// NewConsumer creates a new consumer
func NewConsumer(client *Client, handler MessageHandler) *Consumer {
	return &Consumer{
		client:  client,
		handler: handler,
	}
}

// Start starts consuming messages with multiple workers
func (c *Consumer) Start(ctx context.Context, workers int) error {
	logger.Info("Starting SQS consumer",
		zap.Int("workers", workers),
		zap.String("queue_url", c.client.GetQueueURL()),
	)

	var wg sync.WaitGroup
	errChan := make(chan error, workers)

	// Start worker goroutines
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			if err := c.worker(ctx, workerID); err != nil {
				errChan <- err
			}
		}(i)
	}

	// Wait for all workers to finish
	go func() {
		wg.Wait()
		close(errChan)
	}()

	// Check for errors from workers
	for err := range errChan {
		if err != nil {
			logger.Error("Worker error", zap.Error(err))
			return err
		}
	}

	logger.Info("All consumer workers stopped")
	return nil
}

func (c *Consumer) worker(ctx context.Context, workerID int) error {
	logger.Info("Worker started", zap.Int("worker_id", workerID))

	for {
		select {
		case <-ctx.Done():
			logger.Info("Worker stopping", zap.Int("worker_id", workerID))
			return nil
		default:
			if err := c.pollAndProcess(ctx, workerID); err != nil {
				logger.Error("Error polling messages",
					zap.Int("worker_id", workerID),
					zap.Error(err),
				)
				// Continue polling even if there's an error
				time.Sleep(time.Second)
			}
		}
	}
}

func (c *Consumer) pollAndProcess(ctx context.Context, workerID int) error {
	// Receive messages with long polling
	input := &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(c.client.GetQueueURL()),
		MaxNumberOfMessages: c.client.GetConfig().SQS.MaxMessages,
		WaitTimeSeconds:     c.client.GetConfig().SQS.WaitTimeSeconds,
		MessageAttributeNames: []string{
			"All",
		},
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameAll,
		},
		VisibilityTimeout: c.client.GetConfig().SQS.VisibilityTimeout,
	}

	result, err := c.client.GetSQSClient().ReceiveMessage(ctx, input)
	if err != nil {
		return fmt.Errorf("%w: %v", domain.ErrQueueReceiveFailed, err)
	}

	if len(result.Messages) == 0 {
		// No messages received (long polling timeout)
		return nil
	}

	logger.Debug("Received messages",
		zap.Int("worker_id", workerID),
		zap.Int("count", len(result.Messages)),
	)

	// Process messages
	for _, msg := range result.Messages {
		if err := c.processMessage(ctx, msg); err != nil {
			logger.Error("Failed to process message",
				zap.Int("worker_id", workerID),
				zap.String("message_id", *msg.MessageId),
				zap.Error(err),
			)
			// Don't return error, continue processing other messages
			continue
		}

		// Delete message after successful processing
		if err := c.deleteMessage(ctx, msg); err != nil {
			logger.Error("Failed to delete message",
				zap.Int("worker_id", workerID),
				zap.String("message_id", *msg.MessageId),
				zap.Error(err),
			)
		}
	}

	return nil
}

func (c *Consumer) processMessage(ctx context.Context, msg types.Message) error {
	// Get receive count to track retries
	receiveCount := 1
	if attrs := msg.Attributes; attrs != nil {
		if count, ok := attrs["ApproximateReceiveCount"]; ok {
			fmt.Sscanf(count, "%d", &receiveCount)
		}
	}

	logger.Info("Processing message",
		zap.String("message_id", *msg.MessageId),
		zap.Int("receive_count", receiveCount),
	)

	// Deserialize message body
	var order domain.Order
	if err := json.Unmarshal([]byte(*msg.Body), &order); err != nil {
		logger.Error("Failed to unmarshal message body",
			zap.Error(err),
			zap.String("message_id", *msg.MessageId),
		)
		return fmt.Errorf("%w: %v", domain.ErrMessageDeserializationFailed, err)
	}

	// Update order status
	order.UpdateStatus(domain.OrderStatusProcessing)

	// Process order using handler
	if err := c.handler(ctx, &order); err != nil {
		logger.Error("Handler failed to process order",
			zap.Error(err),
			zap.String("order_id", order.ID),
			zap.String("message_id", *msg.MessageId),
			zap.Int("receive_count", receiveCount),
		)
		return err
	}

	logger.Info("Successfully processed order",
		zap.String("order_id", order.ID),
		zap.String("message_id", *msg.MessageId),
	)

	return nil
}

func (c *Consumer) deleteMessage(ctx context.Context, msg types.Message) error {
	input := &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(c.client.GetQueueURL()),
		ReceiptHandle: msg.ReceiptHandle,
	}

	_, err := c.client.GetSQSClient().DeleteMessage(ctx, input)
	if err != nil {
		return fmt.Errorf("%w: %v", domain.ErrMessageDeletionFailed, err)
	}

	logger.Debug("Message deleted from queue",
		zap.String("message_id", *msg.MessageId),
	)

	return nil
}

// ChangeMessageVisibility extends the visibility timeout of a message
func (c *Consumer) ChangeMessageVisibility(ctx context.Context, receiptHandle string, timeout int32) error {
	input := &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          aws.String(c.client.GetQueueURL()),
		ReceiptHandle:     aws.String(receiptHandle),
		VisibilityTimeout: timeout,
	}

	_, err := c.client.GetSQSClient().ChangeMessageVisibility(ctx, input)
	if err != nil {
		logger.Error("Failed to change message visibility",
			zap.Error(err),
		)
		return err
	}

	return nil
}
