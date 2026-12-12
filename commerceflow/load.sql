-- Conflicting new IDs have no authoritative winner within the same batch.
-- Across batches an already accepted immutable event remains authoritative.
CREATE TEMP TABLE conflicting_events ON COMMIT DROP AS
SELECT event_id
FROM input_events
WHERE reason IS NULL
GROUP BY event_id
HAVING count(DISTINCT raw_event) > 1;

INSERT INTO bronze.quarantine (fingerprint, reason, line_text)
SELECT input.fingerprint, coalesce(input.reason, 'event_id_conflict'), input.line_text
FROM input_events AS input
LEFT JOIN bronze.events AS existing USING (event_id)
LEFT JOIN conflicting_events AS conflict USING (event_id)
WHERE input.reason IS NOT NULL
   OR (existing.event_id IS NOT NULL AND existing.raw_event IS DISTINCT FROM input.raw_event)
   OR (existing.event_id IS NULL AND conflict.event_id IS NOT NULL)
ON CONFLICT DO NOTHING;

CREATE TEMP TABLE affected_entities ON COMMIT DROP AS
WITH accepted AS (
    INSERT INTO bronze.events (event_id, kind, entity_id, occurred_at, raw_event, payload)
    SELECT DISTINCT ON (input.event_id) input.event_id, input.kind, input.entity_id,
           input.occurred_at, input.raw_event, input.payload
    FROM input_events AS input
    LEFT JOIN conflicting_events AS conflict USING (event_id)
    WHERE input.reason IS NULL AND conflict.event_id IS NULL
    ORDER BY input.event_id
    ON CONFLICT (event_id) DO NOTHING
    RETURNING kind, entity_id
)
SELECT DISTINCT kind, entity_id FROM accepted;

DELETE FROM gold.customer_history AS h
USING affected_entities AS a
WHERE a.kind = 'customer' AND a.entity_id = h.customer_id;

WITH at_time AS (
    SELECT DISTINCT ON (e.entity_id, e.occurred_at)
           e.entity_id, e.occurred_at, e.event_id, e.payload->>'region' AS region
    FROM bronze.events AS e
    JOIN affected_entities AS a USING (kind, entity_id)
    WHERE e.kind = 'customer'
    ORDER BY e.entity_id, e.occurred_at, e.event_id DESC
), compared AS (
    SELECT *, lag(region) OVER (PARTITION BY entity_id ORDER BY occurred_at) AS prior_region
    FROM at_time
), history AS (
    SELECT *, lead(occurred_at) OVER (PARTITION BY entity_id ORDER BY occurred_at) AS valid_to
    FROM compared
    WHERE region IS DISTINCT FROM prior_region
)
INSERT INTO gold.customer_history (customer_id, region, valid_from, valid_to, event_id)
SELECT entity_id, region, occurred_at, valid_to, event_id FROM history;

INSERT INTO gold.product (product_id, category, event_id)
SELECT DISTINCT ON (e.entity_id) e.entity_id, e.payload->>'category', e.event_id
FROM bronze.events AS e
JOIN affected_entities AS a USING (kind, entity_id)
WHERE e.kind = 'product'
ORDER BY e.entity_id, e.occurred_at DESC, e.event_id DESC
ON CONFLICT (product_id) DO UPDATE
SET category = excluded.category, event_id = excluded.event_id
WHERE gold.product.event_id <> excluded.event_id;

INSERT INTO silver.orders (
    order_id, customer_id, product_id, placed_at, quantity, unit_price_cents, status, event_id
)
SELECT DISTINCT ON (e.entity_id) e.entity_id, e.payload->>'customer_id', e.payload->>'product_id',
       (e.payload->>'placed_at')::timestamptz, (e.payload->>'quantity')::integer,
       (e.payload->>'unit_price_cents')::bigint,
       e.payload->>'status', e.event_id
FROM bronze.events AS e
JOIN affected_entities AS a USING (kind, entity_id)
WHERE e.kind = 'order'
ORDER BY e.entity_id, e.occurred_at DESC, e.event_id DESC
ON CONFLICT (order_id) DO UPDATE
SET customer_id = excluded.customer_id, product_id = excluded.product_id,
    placed_at = excluded.placed_at, quantity = excluded.quantity,
    unit_price_cents = excluded.unit_price_cents, status = excluded.status,
    event_id = excluded.event_id
WHERE silver.orders.event_id <> excluded.event_id;
