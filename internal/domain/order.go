package domain

import (
	"time"

	"github.com/google/uuid"
)

// OrderStatus represents the status of an order
type OrderStatus string

const (
	OrderStatusPending    OrderStatus = "pending"
	OrderStatusProcessing OrderStatus = "processing"
	OrderStatusCompleted  OrderStatus = "completed"
	OrderStatusFailed     OrderStatus = "failed"
)

// Order represents an order in the system
type Order struct {
	ID          string      `json:"id"`
	CustomerID  string      `json:"customer_id" validate:"required"`
	Items       []OrderItem `json:"items" validate:"required,min=1,dive"`
	TotalAmount float64     `json:"total_amount" validate:"required,gt=0"`
	Status      OrderStatus `json:"status"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
}

// OrderItem represents an item in an order
type OrderItem struct {
	ProductID string  `json:"product_id" validate:"required"`
	Quantity  int     `json:"quantity" validate:"required,gt=0"`
	Price     float64 `json:"price" validate:"required,gt=0"`
}

// CreateOrderRequest represents the request to create a new order
type CreateOrderRequest struct {
	CustomerID  string      `json:"customer_id" binding:"required"`
	Items       []OrderItem `json:"items" binding:"required,min=1,dive"`
	TotalAmount float64     `json:"total_amount" binding:"required,gt=0"`
}

// NewOrder creates a new order from a request
func NewOrder(req CreateOrderRequest) *Order {
	now := time.Now()
	return &Order{
		ID:          uuid.New().String(),
		CustomerID:  req.CustomerID,
		Items:       req.Items,
		TotalAmount: req.TotalAmount,
		Status:      OrderStatusPending,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

// UpdateStatus updates the order status
func (o *Order) UpdateStatus(status OrderStatus) {
	o.Status = status
	o.UpdatedAt = time.Now()
}

// CalculateTotalAmount calculates the total amount from items
func (o *Order) CalculateTotalAmount() float64 {
	var total float64
	for _, item := range o.Items {
		total += item.Price * float64(item.Quantity)
	}
	return total
}

// Validate validates the order data
func (o *Order) Validate() error {
	if o.CustomerID == "" {
		return ErrInvalidOrder
	}
	if len(o.Items) == 0 {
		return ErrInvalidOrder
	}
	if o.TotalAmount <= 0 {
		return ErrInvalidOrder
	}
	return nil
}

// ShouldFail simulates a business logic that determines if an order should fail
// This is for POC purposes to test DLQ functionality
// In production, this would be actual business logic
func (o *Order) ShouldFail() bool {
	// Simulate failure for orders with customer ID containing "fail"
	// or total amount exactly 666.00 (unlucky number for testing)
	if len(o.CustomerID) > 0 && o.CustomerID[len(o.CustomerID)-1] == '0' {
		return true // Fail orders from customers ending with 0
	}
	if o.TotalAmount == 666.00 {
		return true
	}
	return false
}
