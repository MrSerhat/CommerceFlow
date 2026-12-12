"""Version dispatch and validation for the CommerceFlow event contract."""

import json
import re
from datetime import UTC, datetime

MAX_LINE_BYTES = 1024 * 1024
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")
FIELDS = {
    "customer": {"customer_id", "region"},
    "product": {"product_id", "category"},
    "order": {"order_id", "customer_id", "product_id", "unit_price_cents", "status", "placed_at"},
}


def object_from_pairs(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate_json_key")
        value[key] = item
    return value


def invalid_constant(_value):
    raise ValueError("invalid_json_constant")


def identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError("invalid_identifier")
    return value


def bounded_int(value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("invalid_integer")
    return value


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError
        parsed = parsed.astimezone(UTC)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("invalid_timestamp") from error
    if not 1970 <= parsed.year <= 2100:
        raise ValueError("invalid_timestamp")
    return parsed


def parse_event(raw: str) -> tuple[dict, dict]:
    try:
        original = json.loads(
            raw, object_pairs_hook=object_from_pairs, parse_constant=invalid_constant
        )
    except (json.JSONDecodeError, RecursionError) as error:
        raise ValueError("invalid_json") from error
    if not isinstance(original, dict) or original.keys() != {
        "event_id",
        "kind",
        "occurred_at",
        "schema_version",
        "payload",
    }:
        raise ValueError("invalid_envelope")
    identifier(original["event_id"])
    kind, version, payload = original["kind"], original["schema_version"], original["payload"]
    if not isinstance(kind, str) or kind not in FIELDS or not isinstance(payload, dict):
        raise ValueError("invalid_event_kind_or_payload")
    if type(version) is not int or version not in {1, 2} or (version == 2 and kind != "order"):
        raise ValueError("unsupported_schema_version")
    occurred = timestamp(original["occurred_at"])
    quantity_key = "quantity" if version == 1 else "units"
    expected = FIELDS[kind] | ({quantity_key} if kind == "order" else set())
    if payload.keys() != expected:
        raise ValueError("invalid_payload_fields")
    normalized = dict(payload)
    for field in payload:
        if field.endswith("_id") or field == "category":
            identifier(payload[field])
    if kind == "customer" and payload["region"] not in ("EU", "APAC", "NA"):
        raise ValueError("invalid_region")
    if kind == "order":
        normalized["quantity"] = bounded_int(normalized.pop(quantity_key), 1, 1000)
        bounded_int(payload["unit_price_cents"], 0, 1_000_000_000)
        if payload["status"] not in ("paid", "cancelled"):
            raise ValueError("invalid_order_status")
        placed = timestamp(payload["placed_at"])
        if placed > occurred:
            raise ValueError("order_placed_after_event")
        normalized["placed_at"] = placed.isoformat()
    return original, {"occurred_at": occurred, "payload": normalized}
