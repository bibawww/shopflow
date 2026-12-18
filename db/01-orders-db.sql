-- =====================================================================
-- orders_db  (owned by order-service)  — database-per-service pattern
-- =====================================================================
CREATE DATABASE orders_db;
\connect orders_db

-- Orders are HASH-partitioned by id into 4 partitions.
-- The partition key must be part of the primary key in PostgreSQL.
CREATE TABLE orders (
    id             UUID         NOT NULL,
    customer_id    TEXT         NOT NULL,
    status         TEXT         NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'REJECTED')),
    total_amount   NUMERIC(12,2),
    reject_reason  TEXT,
    version        INT          NOT NULL DEFAULT 0,       -- optimistic concurrency / audit of state changes
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
) PARTITION BY HASH (id);

CREATE TABLE orders_p0 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE orders_p1 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE orders_p2 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE orders_p3 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- Secondary index (local index on every partition) for "orders of a customer" queries
CREATE INDEX idx_orders_customer ON orders (customer_id, created_at DESC);

-- Order lines are co-partitioned with orders (same key, same modulus) so a join
-- of one order touches exactly one partition of each table.
CREATE TABLE order_items (
    order_id  UUID  NOT NULL REFERENCES orders (id),
    sku       TEXT  NOT NULL,
    quantity  INT   NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, sku)
) PARTITION BY HASH (order_id);

CREATE TABLE order_items_p0 PARTITION OF order_items FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE order_items_p1 PARTITION OF order_items FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE order_items_p2 PARTITION OF order_items FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE order_items_p3 PARTITION OF order_items FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- Transactional outbox: events are written in the SAME local transaction as business data
CREATE TABLE outbox (
    id            BIGSERIAL    PRIMARY KEY,
    event_id      UUID         NOT NULL UNIQUE,
    topic         TEXT         NOT NULL,
    msg_key       TEXT         NOT NULL,
    payload       JSONB        NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Idempotent consumer: ids of events already applied (Kafka delivers at-least-once)
CREATE TABLE processed_events (
    event_id      UUID         PRIMARY KEY,
    event_type    TEXT         NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
