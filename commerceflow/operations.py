"""Capture operational CDC metrics and keep local alerts with the warehouse."""

import argparse
import json
import os
import sys
from urllib.error import URLError

import psycopg
from confluent_kafka import KafkaException
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from commerceflow.live import (
    CONNECTOR,
    SLOT,
    consumer,
    database_dsn,
    request,
    topic_bounds,
    warehouse_checkpoint,
)
from commerceflow.pipeline import connect

MONITOR_DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE TABLE IF NOT EXISTS bronze.cdc_health (
    run_id text NOT NULL,
    event_type text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    metrics jsonb NOT NULL,
    alerts jsonb NOT NULL,
    PRIMARY KEY (run_id, event_type)
)
"""


def record(run_id, event_type, metrics, alerts):
    with connect(database_dsn("warehouse")) as warehouse:
        warehouse.execute("SELECT pg_advisory_xact_lock(6034107118)")
        warehouse.execute(MONITOR_DDL)
        warehouse.execute(
            """
            INSERT INTO bronze.cdc_health (run_id,event_type,metrics,alerts)
            VALUES (%s,%s,%s,%s)
            ON CONFLICT (run_id,event_type) DO UPDATE SET
                checked_at = statement_timestamp(), metrics = excluded.metrics, alerts = excluded.alerts
            """,
            (run_id, event_type, Jsonb(metrics), Jsonb(alerts)),
        )
    print(
        json.dumps(
            {"run_id": run_id, "event_type": event_type, "metrics": metrics, "alerts": alerts}
        ),
        file=sys.stderr if alerts else sys.stdout,
    )


def kafka_status():
    client = consumer()
    try:
        topic, low, high = topic_bounds(client)
    finally:
        client.close()
    checkpoint = warehouse_checkpoint(database_dsn("warehouse"))
    return {
        "broker_low": low,
        "broker_high": high,
        "warehouse_next_offset": checkpoint["next_offset"] if checkpoint else 0,
        "topic_matches": checkpoint is None or topic == checkpoint["topic_id"],
    }


def replication_status():
    with connect(database_dsn("source"), row_factory=dict_row) as source:
        row = source.execute(
            """
            SELECT active AS slot_active,
                   pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint AS wal_lag_bytes
            FROM pg_replication_slots WHERE slot_name = %s
            """,
            (SLOT,),
        ).fetchone()
    status = request(f"/connectors/{CONNECTOR}/status")
    tasks = status.get("tasks", [])
    return {
        **(row or {"slot_active": False, "wal_lag_bytes": None}),
        "connector_running": status["connector"]["state"] == "RUNNING"
        and bool(tasks)
        and all(task["state"] == "RUNNING" for task in tasks),
    }


def monitor(run_id: str, max_backlog: int, max_wal_bytes: int):
    if min(max_backlog, max_wal_bytes) < 0:
        raise ValueError("Alert thresholds must be nonnegative")
    metrics = {"max_backlog": max_backlog, "max_wal_bytes": max_wal_bytes}
    alerts = []
    try:
        kafka = kafka_status()
        backlog = kafka["broker_high"] - kafka["warehouse_next_offset"]
        metrics.update(kafka, kafka_backlog=max(backlog, 0))
        if (
            not kafka["topic_matches"]
            or not kafka["broker_low"] <= kafka["warehouse_next_offset"] <= kafka["broker_high"]
        ):
            alerts.append("kafka_checkpoint_unusable")
        if backlog > max_backlog:
            alerts.append("kafka_backlog_above_threshold")
    except (psycopg.Error, KafkaException, ValueError):
        alerts.append("kafka_health_unavailable")
    try:
        replica = replication_status()
        metrics.update(replica)
        if not replica["slot_active"] or not replica["connector_running"]:
            alerts.append("replication_inactive")
        wal = replica["wal_lag_bytes"]
        if wal is not None and wal > max_wal_bytes:
            alerts.append("wal_lag_above_threshold")
    except (OSError, URLError, psycopg.Error, ValueError, KeyError):
        alerts.append("replication_health_unavailable")
    record(run_id, "measurement", metrics, alerts)
    return metrics, alerts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("monitor")
    check.add_argument("--run-id", required=True)
    check.add_argument("--max-backlog", type=int, default=os.getenv("CF_CDC_WARN_BACKLOG", "2000"))
    check.add_argument(
        "--max-wal-bytes", type=int, default=os.getenv("CF_CDC_WARN_WAL_BYTES", "67108864")
    )
    failure = commands.add_parser("failure")
    failure.add_argument("--run-id", required=True)
    args = parser.parse_args()
    try:
        if args.command == "monitor":
            monitor(args.run_id, args.max_backlog, args.max_wal_bytes)
        else:
            record(args.run_id, "failure", {}, ["airflow_run_failed"])
    except (psycopg.Error, ValueError) as error:
        print(f"CDC operational check failed ({type(error).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
