package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"

	"github.com/stavagg/wbPetApi/pkg/models"
)

var ErrNotFound = errors.New("order not found")

type Repository struct {
	db *sql.DB
}

type OrderRepository interface {
	GetOrder(ctx context.Context, uid string) (models.Order, error)
	SaveOrder(ctx context.Context, order models.Order) error
}

func New(db *sql.DB) *Repository {
	log.Printf("DEBUG: repository.New got db pointer: %p", db)
	return &Repository{db: db}
}

func (r *Repository) GetOrder(ctx context.Context, uid string) (models.Order, error) {
	var o models.Order
	var deliveryRaw, paymentRaw, itemsRaw []byte

	const q = `
      SELECT
        order_uid,
        track_number,
        entry,
        delivery,
        payment,
        items,
        locale,
        internal_signature,
        customer_id,
        delivery_service,
        shardkey,
        sm_id,
        date_created,
        oof_shard
      FROM orders
      WHERE order_uid = $1
      LIMIT 1
    `
	row := r.db.QueryRowContext(ctx, q, uid)

	err := row.Scan(
		&o.OrderUID,
		&o.TrackNumber,
		&o.Entry,
		&deliveryRaw,
		&paymentRaw,
		&itemsRaw,
		&o.Locale,
		&o.InternalSignature,
		&o.CustomerID,
		&o.DeliveryService,
		&o.ShardKey,
		&o.SmID,
		&o.DateCreated,
		&o.OofShard,
	)
	if err == sql.ErrNoRows {
		return models.Order{}, ErrNotFound
	}
	if err != nil {
		return models.Order{}, err
	}

	if err := json.Unmarshal(deliveryRaw, &o.Delivery); err != nil {
		return models.Order{}, err
	}
	if err := json.Unmarshal(paymentRaw, &o.Payment); err != nil {
		return models.Order{}, err
	}
	if err := json.Unmarshal(itemsRaw, &o.Items); err != nil {
		return models.Order{}, err
	}

	return o, nil
}

func (r *Repository) SaveOrder(ctx context.Context, o models.Order) error {
	// Проверяем, что DB открыта
	if err := r.db.PingContext(ctx); err != nil {
		log.Printf("DEBUG: db ping before SaveOrder failed: %v", err)
		return err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	deliveryJSON, err := json.Marshal(o.Delivery)
	if err != nil {
		return err
	}
	paymentJSON, err := json.Marshal(o.Payment)
	if err != nil {
		return err
	}
	itemsJSON, err := json.Marshal(o.Items)
	if err != nil {
		return err
	}

	const q = `
    INSERT INTO orders (
        order_uid,
        track_number,
        entry,
        delivery,
        payment,
        items,
        locale,
        internal_signature,
        customer_id,
        delivery_service,
        shardkey,
        sm_id,
        date_created,
        oof_shard
    ) VALUES (
        $1, $2, $3, $4::jsonb, $5::jsonb, $6::jsonb,
        $7, $8, $9, $10,
        $11, $12, $13, $14
    )
    ON CONFLICT (order_uid) DO NOTHING
    `
	if _, err = tx.ExecContext(ctx, q,
		o.OrderUID,
		o.TrackNumber,
		o.Entry,
		deliveryJSON,
		paymentJSON,
		itemsJSON,
		o.Locale,
		o.InternalSignature,
		o.CustomerID,
		o.DeliveryService,
		o.ShardKey,
		o.SmID,
		o.DateCreated,
		o.OofShard,
	); err != nil {
		log.Printf("DEBUG: db ExecContext failed: %v", err)
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	// Проверяем после коммита
	if err := r.db.PingContext(ctx); err != nil {
		log.Printf("DEBUG: db ping after SaveOrder failed: %v", err)
		return err
	}
	return nil
}
