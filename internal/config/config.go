package config

import (
	"fmt"
	"kafka-service/pkg/log"

	"github.com/caarlos0/env/v10"
	"github.com/joho/godotenv"
)

type Config struct {
	//Kafka
	KafkaBrokers       []string `env:"KAFKA_BROKERS" envDefault:"localhost:9092"`
	KafkaTopic         string   `env:"KAFKA_TOPIC" envDefault:"test-topic"`
	KafkaConsumerGroup string   `env:"KAFKA_CONSUMER_GROUP" envDefault:"kafka-consumer-group"`

	//Producer
	BatchSize     int `env:"BATCH_SIZE" envDefault:"100"`
	MessagesCount int `env:"MESSAGES_COUNT" envDefault:"200"`

	//Setup Producer
	ProducerRetryMax int `env:"PRODUCER_RETRY_MAX" envDefault:"5"`
	ProducerSleepMs  int `env:"PRODUCER_SLEEP_MS" envDefault:"100"`
}

func Load() (*Config, error) {
	logger := log.NewStdOut(nil)
	if err := godotenv.Load(); err != nil {
		logger.Errorf("Failed to load .env file: %v", err)
		return nil, fmt.Errorf("load .env: %w", err)
	}

	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		logger.Errorf("Failed to parse config: %v", err)
		return nil, fmt.Errorf("parse config: %w", err)
	}

	logger.Info("Configuration loaded successfully")
	return cfg, nil
}
