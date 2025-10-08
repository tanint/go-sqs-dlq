package service

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/tanint/go-sqs-dlq/internal/domain"
	"github.com/tanint/go-sqs-dlq/internal/queue"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

// OrderService handles order business logic
type OrderService struct {
	producer *queue.Producer
}

// NewOrderService creates a new order service
func NewOrderService(producer *queue.Producer) *OrderService {
	return &OrderService{
		producer: producer,
	}
}

// CreateOrder creates a new order and sends it to the queue
func (s *OrderService) CreateOrder(ctx context.Context, req domain.CreateOrderRequest) (*domain.Order, error) {
	// Create order
	order := domain.NewOrder(req)

	// Validate order
	if err := order.Validate(); err != nil {
		logger.Error("Invalid order",
			zap.Error(err),
			zap.String("customer_id", order.CustomerID),
		)
		return nil, err
	}

	// Send to queue
	if err := s.producer.SendOrder(ctx, order); err != nil {
		logger.Error("Failed to send order to queue",
			zap.Error(err),
			zap.String("order_id", order.ID),
		)
		return nil, err
	}

	logger.Info("Order created and sent to queue",
		zap.String("order_id", order.ID),
		zap.String("customer_id", order.CustomerID),
		zap.Float64("total_amount", order.TotalAmount),
	)

	return order, nil
}

// ProcessOrder processes an order (called by consumer)
func (s *OrderService) ProcessOrder(ctx context.Context, order *domain.Order) error {
	logger.Info("Processing order",
		zap.String("order_id", order.ID),
		zap.String("customer_id", order.CustomerID),
		zap.Float64("total_amount", order.TotalAmount),
	)

	// Simulate processing time
	processingTime := time.Duration(rand.Intn(1000)+500) * time.Millisecond
	time.Sleep(processingTime)

	// Check if order should fail (for DLQ testing)
	if order.ShouldFail() {
		logger.Warn("Order processing failed (simulated failure)",
			zap.String("order_id", order.ID),
			zap.String("customer_id", order.CustomerID),
			zap.String("reason", "Business logic determined this order should fail"),
		)
		order.UpdateStatus(domain.OrderStatusFailed)
		return domain.ErrOrderProcessingFailed
	}

	// Simulate random failures (10% chance) for realistic testing
	if rand.Float32() < 0.1 {
		logger.Warn("Order processing failed (random failure)",
			zap.String("order_id", order.ID),
		)
		order.UpdateStatus(domain.OrderStatusFailed)
		return errors.New("random processing failure for testing")
	}

	// Process order successfully
	if err := s.processPayment(ctx, order); err != nil {
		order.UpdateStatus(domain.OrderStatusFailed)
		return err
	}

	if err := s.updateInventory(ctx, order); err != nil {
		order.UpdateStatus(domain.OrderStatusFailed)
		return err
	}

	if err := s.notifyCustomer(ctx, order); err != nil {
		// Non-critical error, just log it
		logger.Warn("Failed to notify customer",
			zap.Error(err),
			zap.String("order_id", order.ID),
		)
	}

	order.UpdateStatus(domain.OrderStatusCompleted)

	logger.Info("Order processed successfully",
		zap.String("order_id", order.ID),
		zap.String("customer_id", order.CustomerID),
		zap.Duration("processing_time", processingTime),
	)

	return nil
}

func (s *OrderService) processPayment(ctx context.Context, order *domain.Order) error {
	logger.Debug("Processing payment",
		zap.String("order_id", order.ID),
		zap.Float64("amount", order.TotalAmount),
	)

	// Simulate payment processing
	time.Sleep(100 * time.Millisecond)

	// Simulate payment failure for very large orders
	if order.TotalAmount > 100000 {
		return fmt.Errorf("payment declined for large amount: %.2f", order.TotalAmount)
	}

	logger.Debug("Payment processed successfully",
		zap.String("order_id", order.ID),
	)

	return nil
}

func (s *OrderService) updateInventory(ctx context.Context, order *domain.Order) error {
	logger.Debug("Updating inventory",
		zap.String("order_id", order.ID),
		zap.Int("item_count", len(order.Items)),
	)

	// Simulate inventory update
	time.Sleep(50 * time.Millisecond)

	logger.Debug("Inventory updated successfully",
		zap.String("order_id", order.ID),
	)

	return nil
}

func (s *OrderService) notifyCustomer(ctx context.Context, order *domain.Order) error {
	logger.Debug("Notifying customer",
		zap.String("order_id", order.ID),
		zap.String("customer_id", order.CustomerID),
	)

	// Simulate notification
	time.Sleep(50 * time.Millisecond)

	logger.Debug("Customer notified successfully",
		zap.String("order_id", order.ID),
	)

	return nil
}
