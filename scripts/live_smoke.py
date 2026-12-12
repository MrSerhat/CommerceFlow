"""Exercise a fresh stack from source transactions to scheduled dbt results."""

import json
import sqlite3
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

from commerceflow.live import (
    configure,
    database_dsn,
    high_watermark,
    load_cdc,
    poll_until,
    prepare,
    request,
    warehouse_checkpoint,
)
from commerceflow.operations import monitor
from commerceflow.outbox import publish
from commerceflow.pipeline import connect

DAG = "commerceflow_cdc"


def make_event(event_id, kind, day, payload):
    version = 2 if kind == "order" else 1
    return json.dumps(
        {
            "event_id": event_id,
            "kind": kind,
            "schema_version": version,
            "occurred_at": f"2025-01-{day:02d}T12:00:00+00:00",
            "payload": payload,
        }
    ).encode()


def airflow(*args, check=True):
    return subprocess.run(
        ["airflow", *args], capture_output=True, text=True, check=check, timeout=35
    )


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def task_logs(run_id):
    for path in Path("/opt/airflow/logs").glob(f"dag_id={DAG}/run_id={run_id}/task_id=*/*.log"):
        print(f"{path.parent.name}:\n{path.read_text(encoding='utf-8')[-4500:]}", flush=True)


def run_dag(run_id):
    triggered = airflow("dags", "trigger", DAG, "--run-id", run_id, check=False)
    require(triggered.returncode == 0, triggered.stdout + triggered.stderr)
    wait_for_dag(run_id)


def wait_for_dag(run_id):
    deadline = time.monotonic() + 210
    while time.monotonic() < deadline:
        result = airflow("dags", "state", DAG, run_id, check=False)
        lines = result.stdout.strip().splitlines()
        state = lines[-1].strip() if result.returncode == 0 and lines else ""
        if state == "success":
            print(f"Airflow DAG {run_id}: success", flush=True)
            return
        if state == "failed":
            task_logs(run_id)
            raise RuntimeError(f"Airflow DAG {run_id} failed")
        time.sleep(3)
    task_logs(run_id)
    raise RuntimeError(f"Airflow DAG {run_id} did not finish")


def sales(warehouse):
    with connect(warehouse) as connection:
        return [
            [day.isoformat(), region, count, int(cents)]
            for day, region, count, cents in connection.execute(
                "SELECT sales_day, region, paid_orders, gross_cents FROM analytics.daily_sales "
                "ORDER BY sales_day, region"
            )
        ]


def warehouse_rows(dsn):
    with connect(dsn) as connection:
        return connection.execute("SELECT count(*) FROM bronze.events").fetchone()[0]


def scheduled_run():
    with sqlite3.connect("file:/opt/airflow/state/airflow.db?mode=ro", uri=True) as metadata:
        row = metadata.execute(
            "SELECT run_id FROM dag_run WHERE dag_id = ? AND run_type = 'scheduled' ORDER BY id",
            (DAG,),
        ).fetchone()
    return row[0] if row else None


def expect_failure(function, message):
    try:
        function()
    except RuntimeError as error:
        require(str(error) == message, str(error))
    else:
        raise RuntimeError(f"Missing expected rollback: {message}")


def main():
    source, warehouse = database_dsn("source"), database_dsn("warehouse")
    prepare()
    customer = {"customer_id": "smoke-customer", "region": "EU"}
    order = {
        "order_id": "smoke-order",
        "customer_id": customer["customer_id"],
        "product_id": "smoke-sku",
        "placed_at": "2025-01-04T11:00:00+00:00",
        "units": 2,
        "unit_price_cents": 1750,
        "status": "paid",
    }
    before_connector = [
        make_event("smoke-customer-initial", "customer", 1, customer),
        make_event("smoke-product", "product", 1, {"product_id": "smoke-sku", "category": "books"}),
        make_event("smoke-order-initial", "order", 4, order),
    ]
    require(publish(source, before_connector) == 3, "Snapshot fixture did not publish three rows")
    configure()
    poll_until(lambda: high_watermark() >= 3, "three snapshot messages")
    poll_until(
        lambda: DAG in airflow("dags", "list", "-o", "json", check=False).stdout,
        "Airflow to register the CommerceFlow DAG",
        timeout=100,
    )
    airflow("dags", "unpause", DAG)
    initial_run_id = poll_until(scheduled_run, "the first scheduled DAG run", timeout=90)
    wait_for_dag(initial_run_id)
    initial_sales = sales(warehouse)
    require(initial_sales == [["2025-01-04", "EU", 1, 3500]], "Unexpected initial dbt sales")
    initial = warehouse_checkpoint(warehouse)
    require(
        (initial["next_offset"], initial["snapshot_events"], initial["wal_events"]) == (3, 3, 0),
        "Expected a three-row Debezium snapshot",
    )

    rolled_back = make_event("smoke-rolled-back", "order", 6, {**order, "units": 7})
    expect_failure(
        lambda: publish(source, [rolled_back], inject_failure=True),
        "Injected source failure before commit",
    )
    updates = [
        make_event("smoke-customer-late", "customer", 3, {**customer, "region": "NA"}),
        make_event("smoke-order-update", "order", 7, {**order, "units": 3}),
    ]
    require(publish(source, updates) == 2, "WAL fixture did not publish two committed rows")
    poll_until(lambda: high_watermark() >= 5, "two committed WAL messages")
    require(high_watermark() == 5, "Unexpected Kafka record from a rolled-back source transaction")
    expect_failure(
        lambda: load_cdc(warehouse, inject_failure=True), "Injected warehouse failure before commit"
    )
    require(
        warehouse_checkpoint(warehouse) == initial and warehouse_rows(warehouse) == 3,
        "Warehouse rows or offsets escaped rollback",
    )

    run_dag("cdc-smoke-wal")
    updated = sales(warehouse)
    require(updated == [["2025-01-04", "NA", 1, 5250]], "Unexpected dbt sales after WAL updates")
    final = warehouse_checkpoint(warehouse)
    require(
        (final["next_offset"], final["snapshot_events"], final["wal_events"]) == (5, 3, 2),
        "Expected two Debezium WAL changes after snapshot",
    )
    require(publish(source, updates) == 0, "Repeated source events must be idempotent")
    run_dag("cdc-smoke-replay")
    require(
        warehouse_checkpoint(warehouse) == final
        and sales(warehouse) == updated
        and warehouse_rows(warehouse) == 5
        and high_watermark() == 5,
        "Replay changed counts, offsets or sales",
    )
    started = time.perf_counter()
    order_count = 1005
    bulk = (
        make_event(
            f"load-{index:05d}",
            "order",
            8,
            {
                **order,
                "order_id": f"load-{index:05d}",
                "units": 1,
            },
        )
        for index in range(order_count)
    )
    require(publish(source, bulk) == order_count, "Synthetic load did not publish all orders")
    expected_offset = 5 + order_count
    poll_until(lambda: high_watermark() == expected_offset, "all synthetic load changes")
    metrics, alerts = monitor("cdc-smoke-backlog", 100, 67_108_864)
    require(
        metrics["kafka_backlog"] == order_count and "kafka_backlog_above_threshold" in alerts,
        "Backlog alert was not raised",
    )
    run_dag("cdc-smoke-load-1")
    require(
        warehouse_checkpoint(warehouse)["next_offset"] == 1005,
        "First scheduled-size batch did not respect its 1,000-record bound",
    )
    run_dag("cdc-smoke-load-2")
    elapsed = time.perf_counter() - started
    require(
        warehouse_checkpoint(warehouse)["next_offset"] == expected_offset
        and sales(warehouse) == [["2025-01-04", "NA", order_count + 1, 5250 + 1750 * order_count]],
        "The two load batches did not reconcile",
    )
    with connect(warehouse) as connection:
        alert_exists = connection.execute(
            "SELECT alerts ? 'kafka_backlog_above_threshold' FROM bronze.cdc_health WHERE run_id=%s",
            ("cdc-smoke-backlog",),
        ).fetchone()
    require(alert_exists == (True,), "The backlog alert was not persisted")
    with connect(source) as connection:
        level = connection.execute("SHOW wal_level").fetchone()[0]
        source_version = connection.execute("SHOW server_version").fetchone()[0]
        plugin, active = connection.execute(
            "SELECT plugin, active FROM pg_replication_slots WHERE slot_name='commerceflow_outbox'"
        ).fetchone()
        replication_access = connection.execute(
            """
            SELECT rolreplication, rolsuper,
                has_table_privilege(rolname,'store.outbox','SELECT'),
                has_table_privilege(rolname,'store.outbox','INSERT')
            FROM pg_roles WHERE rolname='commerceflow_cdc'
            """
        ).fetchone()
    require(
        (level, plugin, active) == ("logical", "pgoutput", True),
        "Debezium replication slot did not remain active",
    )
    require(
        replication_access == (True, False, True, False),
        "The CDC role has unexpected outbox privileges",
    )
    dbt = subprocess.run([".venv/bin/dbt", "--version"], capture_output=True, text=True, check=True)
    dbt_results = json.loads(Path("dbt/target/run_results.json").read_text(encoding="utf-8"))
    tests = [item for item in dbt_results["results"] if item["unique_id"].startswith("test.")]
    require(
        len(tests) == 10 and all(test["status"] == "pass" for test in tests),
        "Expected nine generic dbt tests and one reconciliation test",
    )
    report = {
        "verified_at": datetime.now(UTC).isoformat(),
        "source_version": source_version,
        "wal_level": level,
        "replication_plugin": plugin,
        "replication_slot_active": active,
        "debezium_version": next(
            plugin["version"]
            for plugin in request("/connector-plugins")
            if plugin["class"] == "io.debezium.connector.postgresql.PostgresConnector"
        ),
        "kafka_version": "4.1.1 (pinned service image)",
        "airflow_version": airflow("version").stdout.strip(),
        "dbt_versions": [
            line.strip()
            for line in dbt.stdout.splitlines()
            if line.strip().startswith(("installed:", "- postgres:"))
        ],
        "snapshot_events": final["snapshot_events"],
        "wal_events": final["wal_events"],
        "warehouse_events": final["next_offset"],
        "next_offset": final["next_offset"],
        "initial_dbt_sales": initial_sales,
        "updated_dbt_sales": updated,
        "dbt_tests_passed": len(tests),
        "source_rollback_verified": True,
        "warehouse_rollback_verified": True,
        "replay_verified": True,
        "scheduled_initial_run": initial_run_id,
        "replication_role_restricted": True,
        "load_check": {
            "synthetic_orders": order_count,
            "final_offset": expected_offset,
            "backlog_alert": True,
            "elapsed_seconds": round(elapsed, 3),
        },
        "airflow_runs": {
            run_id: "success"
            for run_id in (
                initial_run_id,
                "cdc-smoke-wal",
                "cdc-smoke-replay",
                "cdc-smoke-load-1",
                "cdc-smoke-load-2",
            )
        },
    }
    print("COMMERCEFLOW_LIVE_RESULT=" + json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
