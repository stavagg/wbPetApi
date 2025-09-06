package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"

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
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers,
		Topic:   cfg.Topic,
		GroupID: cfg.GroupID,
	})
	return NewConsumerWithReader(cfg, repo, cache, r)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("ReadMessage: %w", err)
		}

		// Пропускаем пустые сообщения
		if len(msg.Value) == 0 {
			continue
		}

		var order models.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("Kafka: invalid JSON (skip) at %d:%d err=%v", msg.Partition, msg.Offset, err)
			continue
		}

		// Сохраняем в БД и кэш
		if err := c.repo.SaveOrder(ctx, order); err != nil {
			log.Printf("Kafka: save order failed uid=%s err=%v", order.OrderUID, err)
			continue
		}
		c.cache.Set(order.OrderUID, order)
		log.Printf("Kafka: order saved and cached uid=%s", order.OrderUID)
	}
}
