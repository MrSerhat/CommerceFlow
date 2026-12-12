"""Run CommerceFlow locally."""

import argparse
import json
import sys
from pathlib import Path

from commerceflow.synthetic import Generator, add_generator_arguments, generate


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generator = commands.add_parser("generate")
    generator.add_argument("path", type=Path)
    add_generator_arguments(generator)
    commands.add_parser("init")
    loader = commands.add_parser("load")
    loader.add_argument("path", type=Path)
    commands.add_parser("validate")
    reporter = commands.add_parser("sales")
    reporter.add_argument("--limit", type=int, default=20)
    bench = commands.add_parser("benchmark")
    bench.add_argument("--orders", type=int, default=3000)
    bench.add_argument("--repeats", type=int, default=3)
    bench.add_argument("--seed", type=int, default=74)
    bench.add_argument("--output", type=Path, default=Path("artifacts/benchmark.json"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.command == "generate":
        try:
            config = Generator(
                **{name: getattr(args, name) for name in Generator.__dataclass_fields__}
            )
            print(f"Generated {generate(args.path, config)} records in {args.path}")
            return 0
        except (OSError, ValueError) as error:
            print(f"Error: {error}", file=sys.stderr)
            return 1

    import psycopg

    from commerceflow.bench import benchmark
    from commerceflow.pipeline import initialize, load, local_dsn, sales, validate

    try:
        dsn = local_dsn()
        match args.command:
            case "init":
                initialize(dsn)
                print("Initialized Bronze, Silver and Gold")
            case "load":
                print(f"Processed {load(dsn, args.path)} non-blank input rows")
            case "validate":
                report = validate(dsn)
                print(json.dumps(report, indent=2, default=str))
                return int(not all(report["checks"].values()))
            case "sales":
                if args.limit < 1:
                    raise ValueError("Limit must be positive")
                print(json.dumps(sales(dsn, args.limit), indent=2, default=str))
            case "benchmark":
                profile = benchmark(dsn, args.orders, args.repeats, args.seed)
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(
                    json.dumps(profile, indent=2, default=str) + "\n", encoding="utf-8"
                )
                print(f"Measured {args.repeats} repetitions; report: {args.output}")
    except psycopg.Error as error:
        print(
            f"PostgreSQL error: {type(error).__name__} ({error.sqlstate or 'connection'})",
            file=sys.stderr,
        )
        return 1
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
