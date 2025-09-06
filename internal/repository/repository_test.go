package repository_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"

	"github.com/stavagg/wbPetApi/internal/repository"
	"github.com/stavagg/wbPetApi/pkg/models"
)

func setupDB(t *testing.T) *sql.DB {
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		dsn = "host=localhost port=5432 user=postgres password=postgres dbname=orders_db_test sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	assert.NoError(t, err)
	_, err = db.Exec(`DROP TABLE IF EXISTS orders; CREATE TABLE orders(
        order_uid TEXT PRIMARY KEY,
        track_number TEXT,
        entry TEXT,
        delivery JSONB,
        payment JSONB,
        items JSONB,
        locale TEXT,
        internal_signature TEXT,
        customer_id TEXT,
        delivery_service TEXT,
        shardkey TEXT,
        sm_id INT,
        date_created TIMESTAMPTZ,
        oof_shard TEXT
    );`)
	assert.NoError(t, err)
	return db
}

func TestRepository_SaveAndGetOrder(t *testing.T) {
	db := setupDB(t)
	defer db.Close()
	repo := repository.New(db)

	o := models.Order{
		OrderUID:    "test1",
		TrackNumber: "tn",
		Entry:       "e",
		Delivery:    models.Delivery{Name: "n", Phone: "p", Zip: "z", City: "c", Address: "a", Region: "r", Email: "e@mail"},
		Payment:     models.Payment{Transaction: "t", Currency: "USD", Provider: "p", Amount: 10, PaymentDT: 1, Bank: "b", DeliveryCost: 0, GoodsTotal: 0, CustomFee: 0},
		Items:       []models.Item{{TrackNumber: "tn1", RID: "r", Name: "n", Size: "s", Price: 5, Sale: 0, TotalPrice: 5, NmID: 1, Brand: "b", Status: 0}},
		Locale:      "en", CustomerID: "c", DeliveryService: "ds", ShardKey: "sk", SmID: 0, DateCreated: time.Now().UTC(), OofShard: "oof",
	}
	ctx := context.Background()
	err := repo.SaveOrder(ctx, o)
	assert.NoError(t, err)

	got, err := repo.GetOrder(ctx, "test1")
	assert.NoError(t, err)
	assert.Equal(t, o.OrderUID, got.OrderUID)
	assert.Equal(t, o.Locale, got.Locale)
}

func TestRepository_GetOrder_NotFound(t *testing.T) {
	db := setupDB(t)
	defer db.Close()
	repo := repository.New(db)

	_, err := repo.GetOrder(context.Background(), "missing")
	assert.Equal(t, repository.ErrNotFound, err)
}
