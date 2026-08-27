package kafka

import (
	"context"
	"fmt"

	"github.com/IBM/sarama"

	"kafka-service/internal/config"
	"kafka-service/internal/repository"
	"kafka-service/pkg/log"
)

type producerImpl struct {
	producer sarama.SyncProducer
	topic    string
	logger   *log.Logger
	cfg      *config.Config
}

func NewProducer(cfg *config.Config) (repository.Producer, error) {
	logger := log.NewStdOut(nil)

	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = cfg.ProducerRetryMax
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, config)
	if err != nil {
		logger.Errorf("Failed to create producer: %v", err)
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	logger.Info("Producer created successfully")
	return &producerImpl{
		producer: producer,
		topic:    cfg.KafkaTopic,
		logger:   logger,
		cfg:      cfg,
	}, nil
}

func (p *producerImpl) SendMessage(ctx context.Context, key string, value []byte) error {
	kafkaMsg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(value),
	}

	partition, offset, err := p.producer.SendMessage(kafkaMsg)
	if err != nil {
		p.logger.Errorf("Failed to send message: %v", err)
		return fmt.Errorf("failed to send message: %w", err)
	}

	p.logger.Infof("Message sent: partition=%d, offset=%d, key=%s", partition, offset, key)
	return nil
}

func (p *producerImpl) Close() error {
	return p.producer.Close()
}
