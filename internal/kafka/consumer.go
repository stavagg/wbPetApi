package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stavagg/wbPetApi/internal/repository"
	"github.com/stavagg/wbPetApi/pkg/models"
)

type Cache interface {
	Set(key string, o models.Order)
}

type Consumer struct {
	reader *kafka.Reader
	repo   *repository.Repository
	cache  Cache
}

type Config struct {
	Brokers []string
	Topic   string
	GroupID string
}

func NewConsumer(cfg Config, repo *repository.Repository, cache Cache) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:         cfg.Brokers,
		GroupID:         cfg.GroupID,
		Topic:           cfg.Topic,
		MinBytes:        1,
		MaxBytes:        10e6,
		CommitInterval:  time.Second,
		StartOffset:     kafka.LastOffset,
		ReadLagInterval: -1,
	})
	return &Consumer{
		reader: r,
		repo:   repo,
		cache:  cache,
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) Run(ctx context.Context) error {
	log.Printf("Kafka consumer started: topic=%s group=%s", c.reader.Config().Topic, c.reader.Config().GroupID)
	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				log.Printf("Kafka consumer: contex cancelled, stopping")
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

		if order.OrderUID == "" || len(order.Items) == 0 || order.Payment.Transaction == "" {
			log.Printf("Kafka: invalid order payload (skip) uid=%q", order.OrderUID)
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
