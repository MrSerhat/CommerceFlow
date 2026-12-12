"""Deterministic e-commerce change events with replayable data defects."""

import argparse
import json
import os
import random
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

EPOCH = datetime(2025, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Generator:
    seed: int = 42
    orders: int = 30
    customers: int = 5
    products: int = 4
    duplicate_rate: float = 0.12
    missing_rate: float = 0.10
    late_rate: float = 0.16
    v2_rate: float = 0.35

    def __post_init__(self):
        if min(self.orders, self.customers, self.products) < 1:
            raise ValueError("Order, customer and product counts must be positive")
        for rate in (self.duplicate_rate, self.missing_rate, self.late_rate, self.v2_rate):
            if not 0 <= rate <= 1:
                raise ValueError("Rates must be between 0 and 1")


def event(event_id, kind, occurred_at, payload, schema_version=1):
    return {
        "event_id": event_id,
        "kind": kind,
        "occurred_at": occurred_at.isoformat(),
        "schema_version": schema_version,
        "payload": payload,
    }


def events(config: Generator):
    randomizer = random.Random(config.seed)
    prefix = f"s{config.seed}"
    for index in range(1, config.customers + 1):
        customer = f"{prefix}-c{index:05d}"
        yield event(
            f"{customer}-created",
            "customer",
            EPOCH,
            {"customer_id": customer, "region": randomizer.choice(("EU", "APAC", "NA"))},
        )
    product_prices = {}
    for index in range(1, config.products + 1):
        product = f"{prefix}-p{index:05d}"
        product_prices[product] = randomizer.randrange(600, 25001)
        yield event(
            f"{product}-created",
            "product",
            EPOCH,
            {"product_id": product, "category": randomizer.choice(("home", "sports", "office"))},
        )

    delayed = []
    products = tuple(product_prices)
    for index in range(1, config.orders + 1):
        occurred = EPOCH + timedelta(hours=12, minutes=index * 19)
        customer_number = min(config.customers, int(randomizer.paretovariate(1.5)))
        customer = f"{prefix}-c{customer_number:05d}"
        product = randomizer.choice(products)
        order = f"{prefix}-o{index:08d}"
        if index % 11 == 0:
            yield event(
                f"{order}-customer-change",
                "customer",
                occurred,
                {"customer_id": customer, "region": randomizer.choice(("EU", "APAC", "NA"))},
            )
        version = 2 if randomizer.random() < config.v2_rate else 1
        payload = {
            "order_id": order,
            "customer_id": customer,
            "product_id": product,
            "quantity" if version == 1 else "units": randomizer.randint(1, 5),
            "unit_price_cents": product_prices[product],
            "status": "cancelled" if index % 23 == 0 else "paid",
            "placed_at": occurred.isoformat(),
        }
        if randomizer.random() < config.missing_rate:
            payload.pop("customer_id")
        order_event = event(f"{order}-change", "order", occurred, payload, version)
        if randomizer.random() < config.late_rate:
            delayed.append(order_event)
        else:
            yield order_event
        if randomizer.random() < config.duplicate_rate:
            yield order_event
        # Bound the delivery buffer while still creating out-of-order events.
        if len(delayed) >= 25:
            yield delayed.pop(0)
    yield from delayed


def generate(path: Path, config: Generator) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="\n", dir=path.parent, delete=False
    ) as output:
        staged = Path(output.name)
        try:
            for row in events(config):
                output.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
                count += 1
        except BaseException:
            output.close()
            staged.unlink(missing_ok=True)
            raise
    try:
        os.replace(staged, path)
    finally:
        staged.unlink(missing_ok=True)
    return count


def add_generator_arguments(parser: argparse.ArgumentParser) -> None:
    for name, field in Generator.__dataclass_fields__.items():
        parser.add_argument(
            "--" + name.replace("_", "-"), type=type(field.default), default=field.default
        )
