package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/tanint/go-sqs-dlq/internal/config"
	"github.com/tanint/go-sqs-dlq/internal/queue"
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

	logger.Info("Starting DLQ Monitor",
		zap.String("env", cfg.App.Env),
		zap.Duration("interval", cfg.DLQ.MonitorInterval),
		zap.Bool("auto_reprocess", cfg.DLQ.AutoReprocess),
		zap.String("dlq_url", cfg.SQS.DLQURL),
	)

	// Create context that can be cancelled
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize SQS client
	sqsClient, err := queue.NewClient(ctx, cfg)
	if err != nil {
		logger.Fatal("Failed to create SQS client", zap.Error(err))
	}

	// Initialize DLQ monitor
	dlqMonitor := queue.NewDLQMonitor(sqsClient)

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start monitor in a goroutine
	errChan := make(chan error, 1)
	go func() {
		if err := dlqMonitor.Start(ctx, cfg.DLQ.MonitorInterval); err != nil {
			errChan <- err
		}
	}()

	// Wait for shutdown signal or error
	select {
	case sig := <-sigChan:
		logger.Info("Received shutdown signal",
			zap.String("signal", sig.String()),
		)
		cancel() // Cancel context to stop monitor
	case err := <-errChan:
		logger.Error("DLQ monitor error", zap.Error(err))
		cancel()
	}

	logger.Info("DLQ monitor shutdown complete")
}
