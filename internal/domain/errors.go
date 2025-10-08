package domain

import "errors"

var (
	// ErrInvalidOrder indicates an invalid order
	ErrInvalidOrder = errors.New("invalid order")

	// ErrOrderNotFound indicates an order was not found
	ErrOrderNotFound = errors.New("order not found")

	// ErrOrderProcessingFailed indicates order processing failed
	ErrOrderProcessingFailed = errors.New("order processing failed")

	// ErrQueueSendFailed indicates failed to send message to queue
	ErrQueueSendFailed = errors.New("failed to send message to queue")

	// ErrQueueReceiveFailed indicates failed to receive message from queue
	ErrQueueReceiveFailed = errors.New("failed to receive message from queue")

	// ErrMessageDeserializationFailed indicates failed to deserialize message
	ErrMessageDeserializationFailed = errors.New("failed to deserialize message")

	// ErrMessageDeletionFailed indicates failed to delete message from queue
	ErrMessageDeletionFailed = errors.New("failed to delete message from queue")
)
