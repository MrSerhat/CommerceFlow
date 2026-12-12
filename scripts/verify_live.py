"""Run the CommerceFlow integration check in a fresh local Compose project."""

import argparse
import json
import os
import secrets
import socket
import subprocess
import sys
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]


def free_ports():
    with socket.socket() as warehouse, socket.socket() as airflow:
        warehouse.bind(("127.0.0.1", 0))
        airflow.bind(("127.0.0.1", 0))
        return warehouse.getsockname()[1], airflow.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=PROJECT / "artifacts" / "live-e2e.json")
    args = parser.parse_args()
    target = "commerceflow-cdc-check-" + secrets.token_hex(5)
    database_port, airflow_port = free_ports()
    secret = secrets.token_hex(24)
    environment = dict(
        os.environ,
        POSTGRES_PASSWORD=secret,
        POSTGRES_PORT=str(database_port),
        AIRFLOW_PORT=str(airflow_port),
    )
    compose = [
        "docker",
        "compose",
        "-p",
        target,
        "-f",
        "compose.yaml",
        "-f",
        "compose.live.yaml",
        "--profile",
        "live",
    ]

    def run(*command, **kwargs):
        return subprocess.run([*compose, *command], cwd=PROJECT, env=environment, **kwargs)

    try:
        run("up", "-d", "--build", "--wait", "--wait-timeout", "200", check=True, timeout=550)
        script = (PROJECT / "scripts" / "live_smoke.py").read_text(encoding="utf-8")
        result = run(
            "exec",
            "-T",
            "airflow",
            ".venv/bin/python",
            "-u",
            "-",
            input=script,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=720,
        )
        print(result.stdout.replace(secret, "[redacted]"), end="")
        if result.returncode:
            print(result.stderr.replace(secret, "[redacted]"), file=sys.stderr)
            return 1
        marker = "COMMERCEFLOW_LIVE_RESULT="
        evidence = next(
            line[len(marker) :] for line in result.stdout.splitlines() if line.startswith(marker)
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(json.loads(evidence), indent=2) + "\n", encoding="utf-8")
        return 0
    except (subprocess.SubprocessError, OSError, StopIteration) as error:
        print(f"Live verification failed: {error}", file=sys.stderr)
        diagnostics = run(
            "logs",
            "--tail",
            "30",
            "kafka",
            "connect",
            "airflow",
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=45,
        )
        print(diagnostics.stdout.replace(secret, "[redacted]"), file=sys.stderr, end="")
        return 1
    finally:
        run("down", "--volumes", "--remove-orphans", timeout=95)


if __name__ == "__main__":
    raise SystemExit(main())
