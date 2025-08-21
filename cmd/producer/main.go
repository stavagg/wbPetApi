package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokers := getenv("KAFKA_BROKERS", "localhost:9092")
	topic := getenv("KAFKA_TOPIC", "orders")
	file := flag.String("file", "model.json", "path to JSON file to send")
	flag.Parse()

	data, err := os.ReadFile(*file)
	if err != nil {
		log.Fatalf("read file: %v", err)
	}

	w := &kafka.Writer{
		Addr:         kafka.TCP(splitComma(brokers)...),
		Topic:        topic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.LeastBytes{},
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = w.WriteMessages(ctx, kafka.Message{
		Key:   []byte("order"),
		Value: data,
	})
	if err != nil {
		log.Fatalf("write msg: %v", err)
	}
	log.Println("message sent")
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func splitComma(s string) []string {
	var res []string
	cur := ""
	for _, ch := range s {
		if ch == ',' {
			res = append(res, cur)
			cur = ""
			continue
		}
		cur += string(ch)
	}
	if cur != "" {
		res = append(res, cur)
	}
	return res
}
