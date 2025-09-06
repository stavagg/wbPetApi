CREATE TABLE IF NOT EXISTS orders (
    order_uid TEXT PRIMARY KEY,
    track_number TEXT NOT NULL,
    entry TEXT NOT NULL,

    delivery JSONB,
    payment JSONB,
    items JSONB,

    locale TEXT,
    internal_signature TEXT,
    customer_id TEXT,
    delivery_service TEXT,
    shardkey TEXT,

    sm_id INT,
    date_created TIMESTAMP DEFAULT NOW(),
    oof_shard TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_track_number
    ON orders(track_number);
