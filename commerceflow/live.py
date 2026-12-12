"""Bridge the PostgreSQL outbox, Debezium and the warehouse loader."""

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from commerceflow.contract import MAX_LINE_BYTES
from commerceflow.outbox import PUBLICATION, REPLICATION_ROLE, initialize_source, publish
from commerceflow.pipeline import connect, initialize, load_transaction, source_records, validate

TOPIC = "commerceflow_source.store.outbox"
CONNECTOR = "commerceflow-outbox"
SLOT = "commerceflow_outbox"
PARTITION = 0
PROGRESS_DDL = """
CREATE TABLE IF NOT EXISTS bronze.cdc_checkpoint (
    topic text PRIMARY KEY,
    topic_id text NOT NULL,
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    snapshot_events bigint NOT NULL DEFAULT 0,
    wal_events bigint NOT NULL DEFAULT 0
)
"""


def database_dsn(kind):
    prefix = f"CF_{kind.upper()}"
    return make_conninfo(
        host=os.environ[f"{prefix}_HOST"],
        dbname=os.environ[f"{prefix}_DB"],
        user=os.environ[f"{prefix}_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        port=os.getenv(f"{prefix}_PORT", "5432"),
    )


def brokers():
    return os.getenv("CF_KAFKA", "kafka:9092")


def admin():
    return AdminClient({"bootstrap.servers": brokers()})


def consumer():
    return Consumer(
        {
            "bootstrap.servers": brokers(),
            "group.id": "commerceflow-warehouse",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "allow.auto.create.topics": False,
        }
    )


def request(path, body=None, *, missing_ok=False):
    root = os.getenv("CF_CONNECT_URL", "http://connect:8083").rstrip("/")
    data = None if body is None else json.dumps(body).encode()
    call = Request(
        root + path,
        data=data,
        method="GET" if data is None else "PUT",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(call, timeout=5) as result:
            return json.load(result)
    except HTTPError as error:
        if missing_ok and error.code == 404:
            return None
        raise


def poll_until(check, description, timeout=90):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, KafkaException) as error:
            last_error = type(error).__name__
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {description}; last error: {last_error}")


def prepare():
    initialize_source(database_dsn("source"), os.getenv("CF_REPLICATION_PASSWORD"))
    warehouse = database_dsn("warehouse")
    initialize(warehouse)
    with connect(warehouse) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(6034107117)")
        connection.execute(PROGRESS_DDL)
    kafka = admin()
    future = kafka.create_topics(
        [
            NewTopic(
                TOPIC, num_partitions=1, replication_factor=1, config={"cleanup.policy": "delete"}
            )
        ],
        operation_timeout=10,
        request_timeout=15,
    )[TOPIC]
    try:
        future.result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def configure():
    separate_login = bool(os.getenv("CF_REPLICATION_PASSWORD"))
    connect_timeout = int(os.getenv("CF_CONNECT_READY_SECONDS", "90"))
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": os.environ["CF_SOURCE_HOST"],
        "database.port": os.getenv("CF_SOURCE_PORT", "5432"),
        "database.dbname": os.environ["CF_SOURCE_DB"],
        "database.user": REPLICATION_ROLE if separate_login else os.environ["CF_SOURCE_USER"],
        "database.password": (
            "${env:CF_REPLICATION_PASSWORD}" if separate_login else "${env:CF_SOURCE_PASSWORD}"
        ),
        "topic.prefix": "commerceflow_source",
        "plugin.name": "pgoutput",
        "slot.name": SLOT,
        "publication.name": PUBLICATION,
        "publication.autocreate.mode": "disabled",
        "table.include.list": "store.outbox",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "false",
        "slot.drop.on.stop": "false",
        "errors.tolerance": "none",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    poll_until(lambda: request("/connector-plugins"), "Kafka Connect API", timeout=connect_timeout)
    path = f"/connectors/{CONNECTOR}/config"
    current = request(path, missing_ok=True)
    if current is None or any(current.get(key) != value for key, value in config.items()):
        request(path, config)

    def running():
        status = request(f"/connectors/{CONNECTOR}/status")
        tasks = status.get("tasks", [])
        if status["connector"]["state"] == "FAILED" or any(t["state"] == "FAILED" for t in tasks):
            raise RuntimeError(
                f"Debezium connector/task failed. Inspect the Connect logs for {CONNECTOR}."
            )
        return (
            status["connector"]["state"] == "RUNNING"
            and tasks
            and all(t["state"] == "RUNNING" for t in tasks)
        )

    poll_until(running, "running Debezium connector and task", timeout=connect_timeout)


def decode_envelope(value: bytes) -> tuple[str, bytes]:
    if value is None or len(value) > 2 * MAX_LINE_BYTES:
        raise ValueError("Unexpected null or oversized outbox envelope")
    envelope = json.loads(value)
    if not isinstance(envelope, dict):
        raise ValueError("Debezium outbox envelope must be a JSON object")
    operation = envelope.get("op")
    after = envelope.get("after")
    if operation not in ("c", "r") or not isinstance(after, dict):
        raise ValueError("Expected a Debezium INSERT or snapshot event")
    body = after.get("event_body")
    event = json.loads(body) if isinstance(body, str) else body
    if (
        not isinstance(event, dict)
        or not event.get("event_id")
        or (after.get("event_id") != event["event_id"])
    ):
        raise ValueError("Debezium outbox ID does not match its payload")
    return operation, json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode()


def topic_bounds(client):
    kafka = admin()
    topic = kafka.describe_topics(TopicCollection([TOPIC]), request_timeout=8)[TOPIC].result()
    if [item.id for item in topic.partitions] != [PARTITION]:
        raise ValueError("CommerceFlow requires exactly one outbox partition")
    low, high = client.get_watermark_offsets(TopicPartition(TOPIC, PARTITION), timeout=8)
    return str(topic.topic_id), low, high


def high_watermark():
    client = consumer()
    try:
        return topic_bounds(client)[2]
    finally:
        client.close()


def warehouse_checkpoint(dsn):
    with connect(dsn, row_factory=dict_row) as connection:
        return connection.execute(
            "SELECT * FROM bronze.cdc_checkpoint WHERE topic = %s", (TOPIC,)
        ).fetchone()


def load_cdc(dsn, limit=1000, *, inject_failure=False):
    if not 1 <= limit <= 10000:
        raise ValueError("Choose a CDC batch limit from 1 through 10000")
    client = consumer()
    counts = Counter()
    try:
        with connect(dsn) as connection:
            connection.execute("SELECT pg_advisory_xact_lock(6034107117)")
            identity, low, high = topic_bounds(client)
            checkpoint = connection.execute(
                "SELECT topic_id, next_offset FROM bronze.cdc_checkpoint WHERE topic = %s", (TOPIC,)
            ).fetchone()
            start = checkpoint[1] if checkpoint else 0
            if checkpoint and checkpoint[0] != identity:
                raise ValueError(
                    "Kafka topic identity changed. Restore the matching broker volume."
                )
            if not low <= start <= high:
                raise ValueError(
                    f"CDC checkpoint {start} is outside retained range [{low}, {high}]"
                )
            end = min(high, start + limit)
            if end == start:
                return {"loaded": 0, "next_offset": start, "more_available": False}
            client.assign([TopicPartition(TOPIC, PARTITION, start)])

            def records():
                deadline = time.monotonic() + 45
                for offset in range(start, end):
                    while True:
                        if time.monotonic() >= deadline:
                            raise RuntimeError("Timed out reading the selected CDC batch")
                        message = client.poll(1)
                        if message is not None:
                            break
                    if message.error():
                        raise KafkaException(message.error())
                    if message.offset() != offset:
                        raise ValueError(
                            f"CDC offset gap: expected {offset}, got {message.offset()}"
                        )
                    operation, raw = decode_envelope(message.value())
                    counts[operation] += 1
                    yield raw

            count = load_transaction(connection, records())
            connection.execute(
                """
                INSERT INTO bronze.cdc_checkpoint(topic,topic_id,next_offset,snapshot_events,wal_events)
                VALUES (%s,%s,%s,%s,%s)
                ON CONFLICT (topic) DO UPDATE SET next_offset = excluded.next_offset,
                    snapshot_events = bronze.cdc_checkpoint.snapshot_events + excluded.snapshot_events,
                    wal_events = bronze.cdc_checkpoint.wal_events + excluded.wal_events
                """,
                (TOPIC, identity, end, counts["r"], counts["c"]),
            )
            if inject_failure:
                raise RuntimeError("Injected warehouse failure before commit")
        return {
            "loaded": count,
            "next_offset": end,
            "snapshot_events": counts["r"],
            "wal_events": counts["c"],
            "more_available": end < high,
        }
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("bootstrap")
    health = commands.add_parser("validate")
    health.add_argument("--allow-empty", action="store_true")
    send = commands.add_parser("publish")
    send.add_argument("path", type=Path)
    consume = commands.add_parser("load")
    consume.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()
    try:
        if args.command == "bootstrap":
            prepare()
            configure()
            print("PostgreSQL outbox, Kafka topic and Debezium connector are ready")
        elif args.command == "publish":
            print(
                json.dumps(
                    {"published": publish(database_dsn("source"), source_records(args.path))}
                )
            )
        elif args.command == "validate":
            report = validate(database_dsn("warehouse"))
            if (
                args.allow_empty
                and report["accepted_events"] == 0
                and report["quarantined_records"] == 0
            ):
                report["checks"].pop("orders_present")
            print(json.dumps(report, default=str))
            return int(not all(report["checks"].values()))
        else:
            print(json.dumps(load_cdc(database_dsn("warehouse"), args.limit)))
    except (OSError, RuntimeError, ValueError, KafkaException, psycopg.Error, KeyError) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
