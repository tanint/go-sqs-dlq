package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/tanint/go-sqs-dlq/internal/config"
	"github.com/tanint/go-sqs-dlq/internal/queue"
	"github.com/tanint/go-sqs-dlq/internal/service"
	"github.com/tanint/go-sqs-dlq/pkg/logger"
	"go.uber.org/zap"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		fmt.Printf("Failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	// Initialize logger
	if err := logger.Init(cfg.App.LogLevel, cfg.IsDevelopment()); err != nil {
		fmt.Printf("Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	logger.Info("Starting SQS Consumer",
		zap.String("env", cfg.App.Env),
		zap.Int("workers", cfg.Consumer.Workers),
		zap.String("queue_url", cfg.SQS.QueueURL),
	)

	// Create context that can be cancelled
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize SQS client
	sqsClient, err := queue.NewClient(ctx, cfg)
	if err != nil {
		logger.Fatal("Failed to create SQS client", zap.Error(err))
	}

	// Initialize producer (for potential requeuing)
	producer := queue.NewProducer(sqsClient)

	// Initialize services
	orderService := service.NewOrderService(producer)

	// Create message handler
	messageHandler := orderService.ProcessOrder

	// Initialize consumer
	consumer := queue.NewConsumer(sqsClient, messageHandler)

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start consumer in a goroutine
	errChan := make(chan error, 1)
	go func() {
		if err := consumer.Start(ctx, cfg.Consumer.Workers); err != nil {
			errChan <- err
		}
	}()

	// Wait for shutdown signal or error
	select {
	case sig := <-sigChan:
		logger.Info("Received shutdown signal",
			zap.String("signal", sig.String()),
		)
		cancel() // Cancel context to stop workers
	case err := <-errChan:
		logger.Error("Consumer error", zap.Error(err))
		cancel()
	}

	logger.Info("Consumer shutdown complete")
}
