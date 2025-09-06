package kafka_test

import (
	"context"
	"encoding/json"
	"io" // <-- добавлено
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	cachemocks "github.com/stavagg/wbPetApi/internal/cache/mocks"
	kafkaPkg "github.com/stavagg/wbPetApi/internal/kafka"
	repomocks "github.com/stavagg/wbPetApi/internal/repository/mocks"
	"github.com/stavagg/wbPetApi/pkg/models"
)

type mockReader struct {
	msgs []kafka.Message
	idx  int
}

func (r *mockReader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	if r.idx >= len(r.msgs) {
		// EOF заставит consumer.Run выйти из цикла
		return kafka.Message{}, io.EOF
	}
	msg := r.msgs[r.idx]
	r.idx++
	return msg, nil
}
func (r *mockReader) Close() error { return nil }

func TestConsumer_Run_HappyPath(t *testing.T) {
	valid := models.Order{
		OrderUID:        "u1",
		TrackNumber:     "tn",
		Entry:           "e",
		Delivery:        models.Delivery{Name: "n", Phone: "p", Zip: "z", City: "c", Address: "a", Region: "r", Email: "x@y.z"},
		Payment:         models.Payment{Transaction: "t", Currency: "USD", Provider: "prov", Amount: 1, PaymentDT: 1, Bank: "b", DeliveryCost: 0, GoodsTotal: 0, CustomFee: 0},
		Items:           []models.Item{{TrackNumber: "tn1", RID: "r", Name: "n", Size: "s", Price: 1, Sale: 0, TotalPrice: 1, NmID: 1, Brand: "b", Status: 0}},
		Locale:          "en",
		CustomerID:      "cid",
		DeliveryService: "ds",
		ShardKey:        "sk",
		SmID:            0,
		DateCreated:     time.Now(),
		OofShard:        "oof",
	}
	data, _ := json.Marshal(valid)

	repoMock := new(repomocks.OrderRepository)
	cacheMock := new(cachemocks.OrderCache)
	reader := &mockReader{msgs: []kafka.Message{{Value: data}}}

	// Ожидание вызова SaveOrder с любым контекстом и заказом с правильным UID
	repoMock.
		On("SaveOrder",
			mock.Anything,
			mock.MatchedBy(func(o models.Order) bool {
				return o.OrderUID == valid.OrderUID
			}),
		).
		Return(nil).
		Once()

	// Ожидание вызова Set с ключом и любым заказом с правильным UID
	cacheMock.
		On("Set", valid.OrderUID,
			mock.MatchedBy(func(o models.Order) bool {
				return o.OrderUID == valid.OrderUID
			}),
		).
		Once()

	consumer := kafkaPkg.NewConsumerWithReader(kafkaPkg.Config{}, repoMock, cacheMock, reader)
	err := consumer.Run(context.Background())

	assert.NoError(t, err)
	repoMock.AssertExpectations(t)
	cacheMock.AssertExpectations(t)
}
