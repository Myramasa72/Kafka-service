package service

import (
	"context"

	"kafka-service/internal/repository"
	"kafka-service/pkg/log"
)

type ConsumerService struct {
	consumer repository.Consumer
	logger   *log.Logger
}

func NewConsumerService(consumer repository.Consumer) *ConsumerService {
	return &ConsumerService{
		consumer: consumer,
		logger:   log.NewStdOut(nil),
	}
}

func (s *ConsumerService) Start(ctx context.Context) error {
	return s.consumer.Start(ctx)
}

func (s *ConsumerService) Close() error {
	return s.consumer.Close()
}
