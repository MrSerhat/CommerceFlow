CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.events (
    event_id text COLLATE "C" PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('customer', 'product', 'order')),
    entity_id text NOT NULL,
    occurred_at timestamptz NOT NULL,
    raw_event jsonb NOT NULL,
    payload jsonb NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT transaction_timestamp()
);

CREATE INDEX IF NOT EXISTS events_entity_time
    ON bronze.events (kind, entity_id, occurred_at DESC, event_id DESC);

CREATE TABLE IF NOT EXISTS bronze.quarantine (
    fingerprint text COLLATE "C" NOT NULL CHECK (length(fingerprint) = 64),
    reason text NOT NULL,
    line_text text NOT NULL,
    quarantined_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    PRIMARY KEY (fingerprint, reason)
);

CREATE TABLE IF NOT EXISTS silver.orders (
    order_id text PRIMARY KEY,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    placed_at timestamptz NOT NULL,
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price_cents bigint NOT NULL CHECK (unit_price_cents >= 0),
    status text NOT NULL CHECK (status IN ('paid', 'cancelled')),
    event_id text NOT NULL REFERENCES bronze.events (event_id)
);

CREATE INDEX IF NOT EXISTS orders_placed_time ON silver.orders (placed_at);

CREATE TABLE IF NOT EXISTS gold.customer_history (
    customer_id text NOT NULL,
    region text NOT NULL CHECK (region IN ('EU', 'APAC', 'NA')),
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    event_id text NOT NULL REFERENCES bronze.events (event_id),
    PRIMARY KEY (customer_id, valid_from),
    CHECK (valid_to IS NULL OR valid_to > valid_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS customer_one_current
    ON gold.customer_history (customer_id) WHERE valid_to IS NULL;

CREATE TABLE IF NOT EXISTS gold.product (
    product_id text PRIMARY KEY,
    category text NOT NULL,
    event_id text NOT NULL REFERENCES bronze.events (event_id)
);

CREATE OR REPLACE VIEW gold.order_facts AS
SELECT o.order_id, o.customer_id, h.valid_from AS customer_version, h.region,
       o.product_id, p.category, o.placed_at, o.quantity, o.unit_price_cents, o.status,
       o.quantity::bigint * o.unit_price_cents AS gross_cents
FROM silver.orders AS o
LEFT JOIN gold.customer_history AS h
  ON o.customer_id = h.customer_id
 AND o.placed_at >= h.valid_from
 AND (o.placed_at < h.valid_to OR h.valid_to IS NULL)
LEFT JOIN gold.product AS p USING (product_id);

CREATE OR REPLACE VIEW gold.daily_sales AS
SELECT (placed_at AT TIME ZONE 'UTC')::date AS sales_day,
       region, count(*) AS paid_orders, sum(gross_cents) AS gross_cents
FROM gold.order_facts
WHERE status = 'paid'
GROUP BY 1, 2;
