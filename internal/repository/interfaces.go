package repository

import (
	"context"
)

// interface Producer
type Producer interface {
	SendMessage(ctx context.Context, key string, value []byte) error
	Close() error
}

// interface consumer
type Consumer interface {
	Start(ctx context.Context) error
	Close() error
}
