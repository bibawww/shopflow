-- =====================================================================
-- inventory_db  (owned by inventory-service)
-- =====================================================================
CREATE DATABASE inventory_db;
\connect inventory_db

CREATE TABLE products (
    sku         TEXT           PRIMARY KEY,
    name        TEXT           NOT NULL,
    price       NUMERIC(12,2)  NOT NULL CHECK (price >= 0),
    stock       INT            NOT NULL CHECK (stock >= 0),   -- invariant enforced by the DB itself
    version     INT            NOT NULL DEFAULT 0,            -- optimistic locking for admin updates
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE stock_reservations (
    order_id    UUID         NOT NULL,
    sku         TEXT         NOT NULL REFERENCES products (sku),
    quantity    INT          NOT NULL CHECK (quantity > 0),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, sku)
);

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

CREATE TABLE processed_events (
    event_id      UUID         PRIMARY KEY,
    event_type    TEXT         NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

INSERT INTO products (sku, name, price, stock) VALUES
    ('SKU-LAPTOP',   'Laptop 14"',          899.00,  10),
    ('SKU-PHONE',    'Smartphone',          499.00,  20),
    ('SKU-HEADSET',  'Wireless headset',     79.90,  50),
    ('SKU-MOUSE',    'Mouse',                19.99, 100),
    ('SKU-LIMITED',  'Limited edition box', 150.00,   5);   -- used in the concurrency demo
