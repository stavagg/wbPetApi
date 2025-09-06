package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stavagg/wbPetApi/internal/cache"
	"github.com/stavagg/wbPetApi/internal/repository"
	"github.com/stavagg/wbPetApi/pkg/models"
)

type Consumer struct {
	reader KafkaReader
	repo   repository.OrderRepository
	cache  cache.OrderCache
	cfg    Config
}
type Config struct {
	Brokers []string
	Topic   string
	GroupID string
}

type KafkaReader interface {
	ReadMessage(ctx context.Context) (kafka.Message, error)
	Close() error
}

func NewConsumerWithReader(
	cfg Config,
	repo repository.OrderRepository,
	cache cache.OrderCache,
	reader KafkaReader,
) *Consumer {
	return &Consumer{reader: reader, repo: repo, cache: cache, cfg: cfg}
}

func NewConsumer(
	cfg Config,
	repo repository.OrderRepository,
	cache cache.OrderCache,
) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{ /* ... */ })
	return NewConsumerWithReader(cfg, repo, cache, r)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) Run(ctx context.Context) error {
	log.Printf("Kafka consumer started: topic=%s group=%s", c.cfg.Topic, c.cfg.GroupID)
	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				log.Printf("Kafka consumer: context cancelled, stopping")
				return nil
			}
			log.Printf("Kafka error=%s", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		body := strings.TrimSpace(string(m.Value))
		if body == "" {
			log.Printf("Kafka: empty message at %d:%d", m.Partition, m.Offset)
			continue
		}

		var order models.Order
		if err := json.Unmarshal(m.Value, &order); err != nil {
			log.Printf("Kafka: invalid JSON (skip) at %d:%d err=%v", m.Partition, m.Offset, err)
			continue
		}

		if err := order.Validate(); err != nil {
			log.Printf("Kafka: validation failed uid=%q err=%v", order.OrderUID, err)
			continue
		}

		saveCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = c.repo.SaveOrder(saveCtx, order)
		cancel()
		if err != nil {
			log.Printf("Kafka: save order failed uid=%s err=%v", order.OrderUID, err)
			continue
		}

		c.cache.Set(order.OrderUID, order)
		log.Printf("Kafka: order saved and cached uid=%s offset=%d", order.OrderUID, m.Offset)
	}
}
