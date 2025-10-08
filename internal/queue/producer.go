package queue

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/tanint/go-sqs-dlq/internal/domain"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

// Producer handles sending messages to SQS
type Producer struct {
	client *Client
}

// NewProducer creates a new producer
func NewProducer(client *Client) *Producer {
	return &Producer{
		client: client,
	}
}

// SendOrder sends an order to the queue
func (p *Producer) SendOrder(ctx context.Context, order *domain.Order) error {
	// Serialize order to JSON
	body, err := json.Marshal(order)
	if err != nil {
		logger.Error("Failed to marshal order",
			zap.Error(err),
			zap.String("order_id", order.ID),
		)
		return fmt.Errorf("%w: %v", domain.ErrQueueSendFailed, err)
	}

	// Prepare message attributes
	attributes := map[string]types.MessageAttributeValue{
		"OrderID": {
			DataType:    aws.String("String"),
			StringValue: aws.String(order.ID),
		},
		"CustomerID": {
			DataType:    aws.String("String"),
			StringValue: aws.String(order.CustomerID),
		},
		"TotalAmount": {
			DataType:    aws.String("Number"),
			StringValue: aws.String(fmt.Sprintf("%.2f", order.TotalAmount)),
		},
	}

	// Send message
	input := &sqs.SendMessageInput{
		QueueUrl:          aws.String(p.client.GetQueueURL()),
		MessageBody:       aws.String(string(body)),
		MessageAttributes: attributes,
		MessageGroupId:    nil, // Not using FIFO queue
	}

	result, err := p.client.GetSQSClient().SendMessage(ctx, input)
	if err != nil {
		logger.Error("Failed to send message to SQS",
			zap.Error(err),
			zap.String("order_id", order.ID),
			zap.String("queue_url", p.client.GetQueueURL()),
		)
		return fmt.Errorf("%w: %v", domain.ErrQueueSendFailed, err)
	}

	logger.Info("Order sent to queue",
		zap.String("order_id", order.ID),
		zap.String("message_id", *result.MessageId),
		zap.String("customer_id", order.CustomerID),
		zap.Float64("total_amount", order.TotalAmount),
	)

	return nil
}

// SendBatchOrders sends multiple orders to the queue in a batch
func (p *Producer) SendBatchOrders(ctx context.Context, orders []*domain.Order) error {
	if len(orders) == 0 {
		return nil
	}

	// SQS batch limit is 10 messages
	const batchSize = 10

	for i := 0; i < len(orders); i += batchSize {
		end := i + batchSize
		if end > len(orders) {
			end = len(orders)
		}

		batch := orders[i:end]
		if err := p.sendBatch(ctx, batch); err != nil {
			return err
		}
	}

	return nil
}

func (p *Producer) sendBatch(ctx context.Context, orders []*domain.Order) error {
	entries := make([]types.SendMessageBatchRequestEntry, 0, len(orders))

	for _, order := range orders {
		body, err := json.Marshal(order)
		if err != nil {
			logger.Error("Failed to marshal order in batch",
				zap.Error(err),
				zap.String("order_id", order.ID),
			)
			continue
		}

		entry := types.SendMessageBatchRequestEntry{
			Id:          aws.String(order.ID),
			MessageBody: aws.String(string(body)),
			MessageAttributes: map[string]types.MessageAttributeValue{
				"OrderID": {
					DataType:    aws.String("String"),
					StringValue: aws.String(order.ID),
				},
				"CustomerID": {
					DataType:    aws.String("String"),
					StringValue: aws.String(order.CustomerID),
				},
			},
		}
		entries = append(entries, entry)
	}

	if len(entries) == 0 {
		return nil
	}

	input := &sqs.SendMessageBatchInput{
		QueueUrl: aws.String(p.client.GetQueueURL()),
		Entries:  entries,
	}

	result, err := p.client.GetSQSClient().SendMessageBatch(ctx, input)
	if err != nil {
		logger.Error("Failed to send batch messages to SQS",
			zap.Error(err),
			zap.Int("batch_size", len(entries)),
		)
		return fmt.Errorf("%w: %v", domain.ErrQueueSendFailed, err)
	}

	logger.Info("Batch orders sent to queue",
		zap.Int("successful", len(result.Successful)),
		zap.Int("failed", len(result.Failed)),
	)

	// Log failed messages
	for _, failed := range result.Failed {
		logger.Error("Failed to send message in batch",
			zap.String("id", *failed.Id),
			zap.String("code", *failed.Code),
			zap.String("message", *failed.Message),
		)
	}

	return nil
}
