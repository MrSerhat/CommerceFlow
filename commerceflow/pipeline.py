"""Load a JSONL batch atomically and refresh only affected entity keys."""

import hashlib
import os
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from commerceflow.contract import MAX_LINE_BYTES, parse_event

HERE = Path(__file__).parent
LOCK_KEY = 6_034_107_115
KINDS = {"customer": "customer_id", "product": "product_id", "order": "order_id"}
CREATE_INPUT = """
CREATE TEMP TABLE input_events (
    fingerprint text COLLATE "C" NOT NULL,
    line_text text NOT NULL,
    reason text,
    event_id text COLLATE "C",
    kind text,
    entity_id text,
    occurred_at timestamptz,
    raw_event jsonb,
    payload jsonb
) ON COMMIT DROP
"""
METRICS = """
SELECT (SELECT count(*) FROM bronze.events) AS accepted_events,
       (SELECT count(*) FROM bronze.quarantine) AS quarantined_records,
       (SELECT count(*) FROM silver.orders) AS silver_orders,
       (SELECT count(*) FROM gold.order_facts) AS fact_rows,
       (SELECT count(*) FROM gold.order_facts WHERE region IS NULL OR category IS NULL)
           AS unresolved_facts,
       (SELECT count(*) FROM gold.order_facts WHERE status = 'paid') AS paid_orders,
       (SELECT coalesce(sum(paid_orders), 0)::bigint FROM gold.daily_sales) AS reported_orders,
       (SELECT coalesce(sum(quantity::bigint * unit_price_cents), 0)
        FROM silver.orders WHERE status = 'paid') AS silver_paid_cents,
       (SELECT coalesce(sum(gross_cents), 0) FROM gold.daily_sales) AS gold_paid_cents,
       (SELECT count(*) FROM gold.customer_history AS history
        WHERE EXISTS (
            SELECT 1 FROM gold.customer_history AS prior
            WHERE prior.customer_id = history.customer_id AND prior.valid_from < history.valid_from
              AND (prior.valid_to > history.valid_from OR prior.valid_to IS NULL)
        )) AS overlapping_customer_intervals
"""


def connect(dsn: str, **kwargs):
    return psycopg.connect(dsn, connect_timeout=8, **kwargs)


def initialize(dsn: str) -> None:
    with connect(dsn) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
        connection.execute((HERE / "schema.sql").read_text(encoding="utf-8"))


def source_records(path: Path):
    with path.open("rb") as source:
        while raw := source.readline(MAX_LINE_BYTES + 1):
            if len(raw) > MAX_LINE_BYTES:
                raise ValueError(f"Line exceeded the {MAX_LINE_BYTES:,}-byte event limit")
            if (raw := raw.rstrip(b"\r\n")).strip():
                yield raw


def staging_row(raw: bytes):
    if len(raw) > MAX_LINE_BYTES:
        raise ValueError(f"Event exceeded the {MAX_LINE_BYTES:,}-byte limit")
    fingerprint = hashlib.sha256(raw).hexdigest()
    display = raw.decode("utf-8", errors="replace").replace("\x00", "\\u0000")
    try:
        original, normalized = parse_event(raw.decode("utf-8"))
    except ValueError as error:
        reason = "invalid_utf8" if isinstance(error, UnicodeDecodeError) else str(error)
        return fingerprint, display, reason, None, None, None, None, None, None
    kind = original["kind"]
    return (
        fingerprint,
        display,
        None,
        original["event_id"],
        kind,
        normalized["payload"][KINDS[kind]],
        normalized["occurred_at"],
        Jsonb(original),
        Jsonb(normalized["payload"]),
    )


def load_transaction(connection, records) -> int:
    """Apply the established loader within the caller's PostgreSQL transaction."""
    connection.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
    connection.execute("SET LOCAL statement_timeout = '120s'")
    connection.execute(CREATE_INPUT)
    count = 0
    with connection.cursor() as cursor, cursor.copy("COPY input_events FROM STDIN") as copy:
        for raw in records:
            copy.write_row(staging_row(raw))
            count += 1
    connection.execute((HERE / "load.sql").read_text(encoding="utf-8"))
    return count


def load(dsn: str, path: Path, *, inject_failure: bool = False) -> int:
    with connect(dsn) as connection:
        count = load_transaction(connection, source_records(path))
        if inject_failure:
            raise RuntimeError("Injected failure before commit")
    return count


def validate(dsn: str) -> dict:
    with connect(dsn, row_factory=dict_row) as connection:
        connection.read_only = True
        record = connection.execute(METRICS).fetchone()
    record["checks"] = {
        "orders_present": record["silver_orders"] > 0,
        "all_orders_at_fact_grain": record["silver_orders"] == record["fact_rows"],
        "dimensions_resolved": record["unresolved_facts"] == 0,
        "customer_intervals_disjoint": record["overlapping_customer_intervals"] == 0,
        "order_counts_reconcile": record["paid_orders"] == record["reported_orders"],
        "cents_reconcile": record["silver_paid_cents"] == record["gold_paid_cents"],
    }
    return record


def sales(dsn: str, limit: int) -> list[dict]:
    with connect(dsn, row_factory=dict_row) as connection:
        connection.read_only = True
        return connection.execute(
            "SELECT * FROM gold.daily_sales ORDER BY sales_day, region LIMIT %s", (limit,)
        ).fetchall()


def local_dsn() -> str:
    if dsn := os.getenv("COMMERCEFLOW_DSN"):
        return dsn
    env_file = HERE.parent / ".env"
    if env_file.exists():
        settings = dict(
            line.split("=", 1)
            for line in env_file.read_text(encoding="utf-8-sig").splitlines()
            if line and not line.lstrip().startswith("#") and "=" in line
        )
        if settings.get("POSTGRES_PASSWORD"):
            return make_conninfo(
                host="127.0.0.1",
                port=settings.get("POSTGRES_PORT", "55432"),
                dbname="commerceflow",
                user="commerceflow",
                password=settings["POSTGRES_PASSWORD"],
            )
    raise ValueError("Set COMMERCEFLOW_DSN or configure the local Compose .env file")


@contextmanager
def isolated_database(admin_dsn: str):
    """Create and drop only a freshly generated scratch database."""
    name = "cf_scratch_" + uuid4().hex
    with connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            yield make_conninfo(admin_dsn, dbname=name)
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
