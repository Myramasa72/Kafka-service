package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"kafka-service/internal/config"
	"kafka-service/internal/repository"
	"kafka-service/pkg/log"
)

type ProducerService struct {
	producer repository.Producer
	logger   *log.Logger
	cfg      *config.Config
}

func NewProducerService(producer repository.Producer, cfg *config.Config) *ProducerService {
	return &ProducerService{
		producer: producer,
		logger:   log.NewStdOut(nil),
		cfg:      cfg,
	}
}

func (s *ProducerService) SendMessages(ctx context.Context) error {
	count := s.cfg.MessagesCount
	batchSize := s.cfg.BatchSize
	sleepDuration := time.Duration(s.cfg.ProducerSleepMs) * time.Millisecond

	for i := 0; i < count; i++ {
		data := map[string]interface{}{
			"id":        uuid.New().String(),
			"text":      fmt.Sprintf("Message number %d", i+1),
			"timestamp": time.Now().Unix(),
		}

		jsonData, err := json.Marshal(data)
		if err != nil {
			s.logger.Errorf("Failed to marshal message %d: %v", i, err)
			continue
		}
		key := fmt.Sprintf("key-%d", i%10)

		if err := s.producer.SendMessage(ctx, key, jsonData); err != nil {
			s.logger.Errorf("Failed to send message %d: %v", i, err)
			continue
		}

		if (i+1)%batchSize == 0 {
			s.logger.Infof("Sent %d messages", i+1)
			time.Sleep(sleepDuration)
		}
	}

	return nil
}

func (s *ProducerService) Close() error {
	return s.producer.Close()
}
