"""Measure the PostgreSQL load, incremental update and replay paths."""

import hashlib
import platform
import statistics
import tempfile
import time
from pathlib import Path

from commerceflow.pipeline import connect, initialize, isolated_database, load, validate
from commerceflow.synthetic import Generator, generate


def benchmark(dsn, orders, repeats, seed):
    if orders < 10 or repeats < 1:
        raise ValueError("Benchmark requires at least ten orders and one repetition")
    measurements = {"initial": [], "increment": [], "replay": []}
    with tempfile.TemporaryDirectory(prefix="commerceflow-") as directory:
        initial = Path(directory) / "initial.jsonl"
        increment = Path(directory) / "increment.jsonl"
        profiles = {}
        for stage, target, count, change_seed in (
            ("initial", initial, orders, seed),
            ("increment", increment, max(1, orders // 10), seed + 1),
        ):
            rows = generate(
                target,
                Generator(
                    orders=count,
                    customers=max(5, count // 35),
                    products=max(4, count // 120),
                    seed=change_seed,
                ),
            )
            with target.open("rb") as file:
                digest = hashlib.file_digest(file, "sha256").hexdigest()
            profiles[stage] = {
                "seed": change_seed,
                "generated_orders": count,
                "input_rows": rows,
                "bytes": target.stat().st_size,
                "sha256": digest,
            }
        with connect(dsn) as connection:
            postgres_version = connection.execute("SHOW server_version").fetchone()[0]
        for _ in range(repeats):
            with isolated_database(dsn) as temporary:
                initialize(temporary)
                for stage, target in (
                    ("initial", initial),
                    ("increment", increment),
                    ("replay", increment),
                ):
                    start = time.perf_counter()
                    load(temporary, target)
                    measurements[stage].append(round(time.perf_counter() - start, 6))
                    if stage == "increment":
                        expected = validate(temporary)
                actual = validate(temporary)
                if actual != expected or not all(actual["checks"].values()):
                    raise RuntimeError("Benchmark failed replay or quality validation")
    return {
        "scope": "single-node local PostgreSQL; elapsed seconds include client COPY and commit",
        "excludes": "database creation, input generation, service startup and validation",
        "platform": platform.platform(),
        "python": platform.python_version(),
        "postgresql": postgres_version,
        "repeats": repeats,
        "datasets": profiles,
        "final_counts": actual,
        "seconds": {
            stage: {"runs": runs, "median": statistics.median(runs)}
            for stage, runs in measurements.items()
        },
    }
