import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest

from commerceflow.pipeline import connect, initialize, isolated_database, load, validate
from commerceflow.synthetic import EPOCH, Generator, event, generate


@pytest.fixture
def postgres():
    dsn = os.getenv("COMMERCEFLOW_TEST_DSN")
    if not dsn:
        pytest.skip("Set COMMERCEFLOW_TEST_DSN to test on PostgreSQL")
    with isolated_database(dsn) as database:
        initialize(database)
        yield database


def source(tmp_path, name, *records):
    path = tmp_path / name
    data = "".join(json.dumps(row) + "\n" for row in records)
    path.write_text(data, encoding="utf-8")
    return path


def customer(key, day, region):
    return event(
        key,
        "customer",
        EPOCH + timedelta(days=day),
        {
            "customer_id": "customer",
            "region": region,
        },
    )


def product():
    return event(
        "product-created",
        "product",
        EPOCH,
        {
            "product_id": "sku",
            "category": "office",
        },
    )


def order(key, number, placed, changed, status="paid"):
    return event(
        key,
        "order",
        EPOCH + timedelta(days=changed),
        {
            "order_id": f"order-{number}",
            "customer_id": "customer",
            "product_id": "sku",
            "placed_at": (EPOCH + timedelta(days=placed)).isoformat(),
            "quantity": 2,
            "unit_price_cents": 125,
            "status": status,
        },
    )


def test_end_to_end_idempotency_and_reconciliation(postgres, tmp_path):
    path = tmp_path / "sample.jsonl"
    count = generate(path, Generator(orders=150, missing_rate=0.12, duplicate_rate=0.19))
    assert load(postgres, path) == count
    first = validate(postgres)
    assert first["accepted_events"] < count
    assert first["quarantined_records"] > 0
    assert first["paid_orders"] > 0 and all(first["checks"].values())
    assert load(postgres, path) == count
    assert validate(postgres) == first


def test_late_history_and_status_use_business_placement_time(postgres, tmp_path):
    initial = source(
        tmp_path,
        "initial",
        customer("c1", 0, "EU"),
        customer("c3", 10, "NA"),
        product(),
        order("o1", 1, 7, 7),
        order("o2", 2, 10, 10),
    )
    load(postgres, initial)
    late = source(
        tmp_path,
        "late",
        customer("c2", 5, "APAC"),
        customer("c-same", 8, "APAC"),
        order("o1-cancel", 1, 7, 15, "cancelled"),
        order("o1-older", 1, 7, 9),
    )
    load(postgres, late)
    with connect(postgres) as connection:
        rows = connection.execute(
            "SELECT order_id, region, status, placed_at FROM gold.order_facts ORDER BY order_id"
        ).fetchall()
        assert rows == [
            ("order-1", "APAC", "cancelled", EPOCH + timedelta(days=7)),
            ("order-2", "NA", "paid", EPOCH + timedelta(days=10)),
        ]
        history = connection.execute(
            "SELECT region, valid_from, valid_to FROM gold.customer_history ORDER BY valid_from"
        ).fetchall()
    assert [(row[0], row[1].day, row[2].day if row[2] else None) for row in history] == [
        ("EU", 1, 6),
        ("APAC", 6, 11),
        ("NA", 11, None),
    ]
    assert validate(postgres)["gold_paid_cents"] == 250


def test_failure_rolls_back_layers_and_replay_recovers(postgres, tmp_path):
    initial = source(tmp_path, "first", customer("c1", 0, "EU"), product(), order("o1", 1, 1, 1))
    load(postgres, initial)
    before = validate(postgres)
    second = source(tmp_path, "second", customer("c2", 2, "NA"), order("o2", 2, 3, 3))
    with second.open("ab") as handle:
        handle.write(b'{"bad":true}\n')
    with pytest.raises(RuntimeError, match="Injected failure"):
        load(postgres, second, inject_failure=True)
    assert validate(postgres) == before
    load(postgres, second)
    after = validate(postgres)
    assert after["gold_paid_cents"] == 500
    assert after["quarantined_records"] == 1
    assert all(after["checks"].values())


def test_missing_dimension_recovers_and_conflicting_id_quarantines(postgres, tmp_path):
    pending = source(
        tmp_path,
        "pending",
        order("o1", 1, 1, 1),
        customer("c-conflict", 0, "EU"),
        customer("c-conflict", 0, "NA"),
    )
    load(postgres, pending)
    before = validate(postgres)
    assert before["accepted_events"] == 1
    assert before["quarantined_records"] == 2
    assert not before["checks"]["dimensions_resolved"]
    load(postgres, source(tmp_path, "late", customer("c1", 0, "EU"), product()))
    load(
        postgres,
        source(tmp_path, "conflict", customer("c1", 0, "APAC"), order("o1", 1, 1, 1, "cancelled")),
    )
    after = validate(postgres)
    assert after["quarantined_records"] == 4
    assert after["gold_paid_cents"] == 250
    assert all(after["checks"].values())


def test_concurrent_replays_serialize(postgres, tmp_path):
    path = source(tmp_path, "events", customer("c1", 0, "EU"), product(), order("o1", 1, 1, 1))
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(lambda _: load(postgres, path), range(2))) == [3, 3]
    report = validate(postgres)
    assert report["accepted_events"] == 3
    assert report["gold_paid_cents"] == 250
