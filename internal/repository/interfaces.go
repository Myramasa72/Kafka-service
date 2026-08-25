package repository

import (
	"context"
	"kafka-service/internal/domain"
)

// interface Producer
type Producer interface {
	SendMessage(ctx context.Context, key string, msg domain.Message) error
	Close() error
}

// interface consumer
type Consumer interface {
	Start(ctx context.Context) error
	Close() error
}
