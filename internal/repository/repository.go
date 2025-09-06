package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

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
	return &Repository{db: db}
}

func (r *Repository) GetOrder(ctx context.Context, uid string) (models.Order, error) {
	var o models.Order

	// временные буферы для JSONB полей
	var deliveryRaw []byte
	var paymentRaw []byte
	var itemsRaw []byte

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

	// распаковываем JSONB во вложенные структуры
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

func (r *Repository) LoadRecentOrders(ctx context.Context, limit int) ([]models.Order, error) {
	if limit <= 0 {
		limit = 100
	}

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
      ORDER BY date_created DESC
      LIMIT $1
    `
	rows, err := r.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []models.Order

	for rows.Next() {
		var o models.Order
		var deliveryRaw, paymentRaw, itemsRaw []byte

		if err := rows.Scan(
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
		); err != nil {
			return nil, err
		}

		if err := json.Unmarshal(deliveryRaw, &o.Delivery); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(paymentRaw, &o.Payment); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(itemsRaw, &o.Items); err != nil {
			return nil, err
		}

		result = append(result, o)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

func (r *Repository) SaveOrder(ctx context.Context, o models.Order) error {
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
	_, err = tx.ExecContext(ctx, q,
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
		o.DateCreated, // timestamptz
		o.OofShard,
	)
	if err != nil {
		return err
	}

	return tx.Commit()
}
