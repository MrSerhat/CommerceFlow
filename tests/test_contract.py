import json
from dataclasses import replace

import pytest

from commerceflow.contract import parse_event
from commerceflow.synthetic import Generator, events, generate


def order():
    return next(
        row for row in events(Generator(v2_rate=1, missing_rate=0)) if row["kind"] == "order"
    )


def test_v2_alias_and_exact_amount():
    source = order()
    original, normalized = parse_event(json.dumps(source))
    assert original == source
    assert normalized["payload"]["quantity"] == source["payload"]["units"]
    assert "units" not in normalized["payload"]
    assert type(normalized["payload"]["unit_price_cents"]) is int


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("units", True, "invalid_integer"),
        ("unit_price_cents", -1, "invalid_integer"),
        ("placed_at", "2025-01-01", "invalid_timestamp"),
        ("placed_at", "2099-01-01T00:00:00Z", "order_placed_after_event"),
        ("status", "unknown", "invalid_order_status"),
        ("customer_id", None, "invalid_identifier"),
    ],
)
def test_invalid_order_fields(field, value, reason):
    source = order()
    source["payload"][field] = value
    with pytest.raises(ValueError, match=reason):
        parse_event(json.dumps(source))


def test_duplicate_json_fields_are_rejected():
    with pytest.raises(ValueError, match="duplicate_json_key"):
        parse_event('{"kind":"order","kind":"product"}')


def test_generator_delivers_seeded_defects_and_relationships(tmp_path):
    model = Generator(orders=32, seed=1, duplicate_rate=1, missing_rate=1, late_rate=1, v2_rate=1)
    source = list(events(model))
    products = {row["payload"]["product_id"] for row in source if row["kind"] == "product"}
    orders = [row for row in source if row["kind"] == "order"]
    unique = {row["event_id"] for row in orders}
    assert len(orders) == 64 and len(unique) == 32
    assert all(row["schema_version"] == 2 and "customer_id" not in row["payload"] for row in orders)
    assert {row["payload"]["product_id"] for row in orders} <= products
    second_delivery_index = [
        i for i, row in enumerate(source) if row["event_id"] == orders[0]["event_id"]
    ]
    assert second_delivery_index[1] - second_delivery_index[0] > 1
    first, second = tmp_path / "first.jsonl", tmp_path / "second.jsonl"
    generate(first, model)
    generate(second, model)
    assert first.read_bytes() == second.read_bytes()
    generate(second, replace(model, seed=2))
    assert first.read_bytes() != second.read_bytes()
