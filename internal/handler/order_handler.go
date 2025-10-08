package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tanint/go-sqs-dlq/internal/domain"
	"github.com/tanint/go-sqs-dlq/internal/service"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

// OrderHandler handles order-related HTTP requests
type OrderHandler struct {
	orderService *service.OrderService
}

// NewOrderHandler creates a new order handler
func NewOrderHandler(orderService *service.OrderService) *OrderHandler {
	return &OrderHandler{
		orderService: orderService,
	}
}

// CreateOrder handles POST /orders
func (h *OrderHandler) CreateOrder(c *gin.Context) {
	var req domain.CreateOrderRequest

	// Bind and validate request
	if err := c.ShouldBindJSON(&req); err != nil {
		logger.Error("Invalid request body",
			zap.Error(err),
			zap.String("path", c.Request.URL.Path),
		)
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_request",
			"message": err.Error(),
		})
		return
	}

	// Create order
	order, err := h.orderService.CreateOrder(c.Request.Context(), req)
	if err != nil {
		logger.Error("Failed to create order",
			zap.Error(err),
		)

		statusCode := http.StatusInternalServerError
		if err == domain.ErrInvalidOrder {
			statusCode = http.StatusBadRequest
		}

		c.JSON(statusCode, gin.H{
			"error":   "order_creation_failed",
			"message": err.Error(),
		})
		return
	}

	// Return created order
	c.JSON(http.StatusCreated, gin.H{
		"success": true,
		"data":    order,
		"message": "Order created and queued for processing",
	})
}

// CreateBatchOrders handles POST /orders/batch
func (h *OrderHandler) CreateBatchOrders(c *gin.Context) {
	var requests []domain.CreateOrderRequest

	if err := c.ShouldBindJSON(&requests); err != nil {
		logger.Error("Invalid batch request body",
			zap.Error(err),
		)
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_request",
			"message": err.Error(),
		})
		return
	}

	if len(requests) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_request",
			"message": "at least one order is required",
		})
		return
	}

	if len(requests) > 10 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_request",
			"message": "maximum 10 orders per batch",
		})
		return
	}

	// Create orders
	orders := make([]*domain.Order, 0, len(requests))
	for _, req := range requests {
		order, err := h.orderService.CreateOrder(c.Request.Context(), req)
		if err != nil {
			logger.Error("Failed to create order in batch",
				zap.Error(err),
			)
			// Continue with other orders
			continue
		}
		orders = append(orders, order)
	}

	c.JSON(http.StatusCreated, gin.H{
		"success": true,
		"data": gin.H{
			"created": len(orders),
			"total":   len(requests),
			"orders":  orders,
		},
		"message": "Batch orders processed",
	})
}
