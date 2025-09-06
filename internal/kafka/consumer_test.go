package kafka_test

import (
	"context"
	"encoding/json"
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

// mockReader implements kafkaPkg.KafkaReader for testing
type mockReader struct {
	msgs []kafka.Message
	idx  int
}

func (r *mockReader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	if r.idx >= len(r.msgs) {
		return kafka.Message{}, ctx.Err()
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

	repoMock.
		On("SaveOrder", mock.Anything, valid).
		Return(nil).
		Once()
	cacheMock.
		On("Set", "u1", valid).
		Once()

	cfg := kafkaPkg.Config{}
	consumer := kafkaPkg.NewConsumerWithReader(cfg, repoMock, cacheMock, reader)
	err := consumer.Run(context.Background())

	assert.NoError(t, err)
	repoMock.AssertExpectations(t)
	cacheMock.AssertExpectations(t)
}

func TestConsumer_Run_InvalidJSON(t *testing.T) {
	repoMock := new(repomocks.OrderRepository)
	cacheMock := new(cachemocks.OrderCache)
	reader := &mockReader{msgs: []kafka.Message{{Value: []byte("{bad")}}}

	consumer := kafkaPkg.NewConsumerWithReader(kafkaPkg.Config{}, repoMock, cacheMock, reader)
	err := consumer.Run(context.Background())

	assert.NoError(t, err)
	repoMock.AssertNotCalled(t, "SaveOrder", mock.Anything, mock.Anything)
}

func TestConsumer_Run_ValidationFail(t *testing.T) {
	// missing required order_uid
	bad := `{"locale":"en"}`
	repoMock := new(repomocks.OrderRepository)
	cacheMock := new(cachemocks.OrderCache)
	reader := &mockReader{msgs: []kafka.Message{{Value: []byte(bad)}}}

	consumer := kafkaPkg.NewConsumerWithReader(kafkaPkg.Config{}, repoMock, cacheMock, reader)
	err := consumer.Run(context.Background())

	assert.NoError(t, err)
	repoMock.AssertNotCalled(t, "SaveOrder", mock.Anything, mock.Anything)
}
