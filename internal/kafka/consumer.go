package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/IBM/sarama"

	"kafka-service/internal/config"
	"kafka-service/internal/repository"
	"kafka-service/pkg/log"
)

type consumerImpl struct {
	consumer sarama.ConsumerGroup
	topic    string
	group    string
	logger   *log.Logger
	cfg      *config.Config
}

type consumerHandler struct {
	logger *log.Logger
}

func NewConsumer(cfg *config.Config) (repository.Consumer, error) {
	logger := log.NewStdOut(nil)

	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.KafkaConsumerGroup, config)
	if err != nil {
		logger.Errorf("Failed to create consumer group: %v", err)
		return nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	logger.Info("Consumer created successfully")
	return &consumerImpl{
		consumer: consumer,
		topic:    cfg.KafkaTopic,
		group:    cfg.KafkaConsumerGroup,
		logger:   logger,
		cfg:      cfg,
	}, nil
}

func (c *consumerImpl) Start(ctx context.Context) error {
	handler := &consumerHandler{
		logger: c.logger,
	}

	go func() {
		for {
			if err := c.consumer.Consume(ctx, []string{c.topic}, handler); err != nil {
				c.logger.Errorf("Consumer error: %v", err)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	return nil
}

func (c *consumerImpl) Close() error {
	return c.consumer.Close()
}

func (h *consumerHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	count := 0
	for msg := range claim.Messages() {
		count++

		var data map[string]interface{}
		if err := json.Unmarshal(msg.Value, &data); err != nil {
			h.logger.Warnf("Failed to unmarshal message: %v", err)
			continue
		}

		h.logger.Infof("Received message: key=%s, offset=%d, partition=%d, count=%d",
			string(msg.Key), msg.Offset, msg.Partition, count)

		session.MarkMessage(msg, "")
	}
	return nil
}
