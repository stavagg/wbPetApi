CREATE TABLE IF NOT EXISTS orders (
order_uid text PRIMARY KEY,
track_number text NOT NULL,
entry text NOT NULL,

delivery jsonb NOT NULL,
payment jsonb NOT NULL,
items jsonb NOT NULL,

locale text NOT NULL,
internal_signature text NOT NULL,
customer_id text NOT NULL,
delivery_service text NOT NULL,
shardkey text NOT NULL,
sm_id integer NOT NULL,
date_created timestamptz NOT NULL,
oof_shard text NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_date_created ON orders(date_created DESC);

CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_track_number ON orders(track_number);
