package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"kafka-service/internal/config"
	"kafka-service/internal/kafka"
	"kafka-service/internal/service"
	"kafka-service/pkg/log"
)

func main() {
	logger := log.NewStdOut(nil)
	log.SetLogger(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Fatalf("Failed to load config: %v", err)
	}

	consumer, err := kafka.NewConsumer(cfg)
	if err != nil {
		logger.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	consumerService := service.NewConsumerService(consumer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := consumerService.Start(ctx); err != nil {
		logger.Fatalf("Failed to start consumer: %v", err)
	}

	logger.Info("Consumer started. Waiting for messages...")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down consumer...")
}
