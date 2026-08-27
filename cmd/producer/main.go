package main

import (
	"context"
	"os"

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
		logger.Errorf("Failed to load config: %v", err)
		os.Exit(1)
	}

	producer, err := kafka.NewProducer(cfg)
	if err != nil {
		logger.Errorf("Failed to create producer: %v", err)
		os.Exit(1)
	}
	defer producer.Close()

	producerService := service.NewProducerService(producer, cfg)

	logger.Infof("Starting producer. Sending %d messages...", cfg.MessagesCount)

	ctx := context.Background()
	if err := producerService.SendMessages(ctx); err != nil {
		logger.Errorf("Failed to send messages: %v", err)
	}

	logger.Infof("All %d messages sent!", cfg.MessagesCount)
}
