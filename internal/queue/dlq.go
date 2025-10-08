package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/tanint/go-sqs-dlq/internal/domain"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

// DLQMonitor handles monitoring and processing DLQ messages
type DLQMonitor struct {
	client *Client
}

// NewDLQMonitor creates a new DLQ monitor
func NewDLQMonitor(client *Client) *DLQMonitor {
	return &DLQMonitor{
		client: client,
	}
}

// DLQMessage represents a message in the DLQ with metadata
type DLQMessage struct {
	Order         *domain.Order
	MessageID     string
	ReceiptHandle string
	SentTimestamp time.Time
	ReceiveCount  int
}

// Start starts monitoring the DLQ
func (m *DLQMonitor) Start(ctx context.Context, interval time.Duration) error {
	logger.Info("Starting DLQ monitor",
		zap.Duration("interval", interval),
		zap.String("dlq_url", m.client.GetDLQURL()),
	)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("DLQ monitor stopping")
			return nil
		case <-ticker.C:
			if err := m.checkDLQ(ctx); err != nil {
				logger.Error("Error checking DLQ", zap.Error(err))
			}
		}
	}
}

func (m *DLQMonitor) checkDLQ(ctx context.Context) error {
	// Get queue attributes to check message count
	attrs, err := m.getQueueAttributes(ctx)
	if err != nil {
		return err
	}

	messageCount := 0
	if count, ok := attrs["ApproximateNumberOfMessages"]; ok {
		fmt.Sscanf(count, "%d", &messageCount)
	}

	if messageCount == 0 {
		logger.Debug("No messages in DLQ")
		return nil
	}

	logger.Warn("Messages found in DLQ",
		zap.Int("count", messageCount),
	)

	// Receive messages from DLQ
	messages, err := m.receiveMessages(ctx)
	if err != nil {
		return err
	}

	// Process each message
	for _, msg := range messages {
		m.analyzeDLQMessage(ctx, msg)
	}

	return nil
}

func (m *DLQMonitor) getQueueAttributes(ctx context.Context) (map[string]string, error) {
	input := &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(m.client.GetDLQURL()),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameAll,
		},
	}

	result, err := m.client.GetSQSClient().GetQueueAttributes(ctx, input)
	if err != nil {
		return nil, err
	}

	return result.Attributes, nil
}

func (m *DLQMonitor) receiveMessages(ctx context.Context) ([]DLQMessage, error) {
	input := &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(m.client.GetDLQURL()),
		MaxNumberOfMessages: 10,
		MessageAttributeNames: []string{
			"All",
		},
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameAll,
		},
		VisibilityTimeout: 30,
	}

	result, err := m.client.GetSQSClient().ReceiveMessage(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", domain.ErrQueueReceiveFailed, err)
	}

	messages := make([]DLQMessage, 0, len(result.Messages))
	for _, msg := range result.Messages {
		var order domain.Order
		if err := json.Unmarshal([]byte(*msg.Body), &order); err != nil {
			logger.Error("Failed to unmarshal DLQ message",
				zap.Error(err),
				zap.String("message_id", *msg.MessageId),
			)
			continue
		}

		receiveCount := 0
		if count, ok := msg.Attributes["ApproximateReceiveCount"]; ok {
			fmt.Sscanf(count, "%d", &receiveCount)
		}

		var sentTime time.Time
		if timestamp, ok := msg.Attributes["SentTimestamp"]; ok {
			var ms int64
			fmt.Sscanf(timestamp, "%d", &ms)
			sentTime = time.Unix(0, ms*int64(time.Millisecond))
		}

		messages = append(messages, DLQMessage{
			Order:         &order,
			MessageID:     *msg.MessageId,
			ReceiptHandle: *msg.ReceiptHandle,
			SentTimestamp: sentTime,
			ReceiveCount:  receiveCount,
		})
	}

	return messages, nil
}

func (m *DLQMonitor) analyzeDLQMessage(ctx context.Context, msg DLQMessage) {
	logger.Warn("Analyzing DLQ message",
		zap.String("message_id", msg.MessageID),
		zap.String("order_id", msg.Order.ID),
		zap.String("customer_id", msg.Order.CustomerID),
		zap.Float64("total_amount", msg.Order.TotalAmount),
		zap.Int("receive_count", msg.ReceiveCount),
		zap.Time("sent_at", msg.SentTimestamp),
	)

	// Log why the order might have failed
	if msg.Order.ShouldFail() {
		logger.Warn("Order in DLQ matches failure condition",
			zap.String("order_id", msg.Order.ID),
			zap.String("customer_id", msg.Order.CustomerID),
		)
	}

	// In production, you might want to:
	// 1. Send alerts/notifications
	// 2. Store in database for manual review
	// 3. Implement auto-retry with modified parameters
	// 4. Archive to S3 for audit trail
}

// ReprocessMessage attempts to reprocess a message from DLQ to main queue
func (m *DLQMonitor) ReprocessMessage(ctx context.Context, msg DLQMessage) error {
	logger.Info("Reprocessing DLQ message",
		zap.String("message_id", msg.MessageID),
		zap.String("order_id", msg.Order.ID),
	)

	// Send back to main queue
	producer := NewProducer(m.client)
	if err := producer.SendOrder(ctx, msg.Order); err != nil {
		return err
	}

	// Delete from DLQ
	deleteInput := &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(m.client.GetDLQURL()),
		ReceiptHandle: aws.String(msg.ReceiptHandle),
	}

	_, err := m.client.GetSQSClient().DeleteMessage(ctx, deleteInput)
	if err != nil {
		logger.Error("Failed to delete message from DLQ after reprocess",
			zap.Error(err),
			zap.String("message_id", msg.MessageID),
		)
		return err
	}

	logger.Info("Successfully reprocessed DLQ message",
		zap.String("message_id", msg.MessageID),
		zap.String("order_id", msg.Order.ID),
	)

	return nil
}

// PurgeQueue removes all messages from DLQ (use with caution)
func (m *DLQMonitor) PurgeQueue(ctx context.Context) error {
	logger.Warn("Purging DLQ - all messages will be deleted")

	input := &sqs.PurgeQueueInput{
		QueueUrl: aws.String(m.client.GetDLQURL()),
	}

	_, err := m.client.GetSQSClient().PurgeQueue(ctx, input)
	if err != nil {
		return err
	}

	logger.Info("DLQ purged successfully")
	return nil
}
