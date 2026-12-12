"""Run the CommerceFlow integration check in a fresh local Compose project."""

import argparse
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from pathlib import Path

from warehouse_recovery import verify_recovery

PROJECT = Path(__file__).resolve().parents[1]
RESULT = "COMMERCEFLOW_LIVE_RESULT="


def free_ports():
    with socket.socket() as warehouse, socket.socket() as airflow:
        warehouse.bind(("127.0.0.1", 0))
        airflow.bind(("127.0.0.1", 0))
        return warehouse.getsockname()[1], airflow.getsockname()[1]


def wait_for_state(run, sql, expected, timeout=150):
    program = (
        "import json,sqlite3,sys; "
        "db=sqlite3.connect('file:/opt/airflow/state/airflow.db?mode=ro',uri=True); "
        "print(json.dumps(db.execute(sys.argv[1]).fetchone()))"
    )
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        response = run(
            "exec",
            "-T",
            "airflow",
            ".venv/bin/python",
            "-c",
            program,
            sql,
            capture_output=True,
            encoding="utf-8",
            check=True,
            timeout=20,
        )
        last = json.loads(response.stdout)
        if last and last[0] == expected:
            return last
        if last and last[0] in ("failed", "success"):
            break
        time.sleep(2)
    raise RuntimeError(f"Airflow state {last!r} did not reach {expected}")


def verify_retry(run):
    run_id = "cdc-smoke-capture-retry"
    capture = (
        "SELECT state,try_number FROM task_instance WHERE dag_id='commerceflow_cdc' "
        "AND task_id='capture_changes' AND run_id='cdc-smoke-capture-retry'"
    )
    run("pause", "connect", check=True, timeout=30)
    try:
        run(
            "exec",
            "-T",
            "airflow",
            "airflow",
            "dags",
            "trigger",
            "commerceflow_cdc",
            "--run-id",
            run_id,
            check=True,
            timeout=45,
        )
        first = wait_for_state(run, capture, "up_for_retry")
    finally:
        run("unpause", "connect", check=True, timeout=30)
    final = wait_for_state(run, capture, "success")
    wait_for_state(
        run,
        "SELECT state FROM dag_run WHERE dag_id='commerceflow_cdc' "
        "AND run_id='cdc-smoke-capture-retry'",
        "success",
    )
    if final[1] <= first[1]:
        raise RuntimeError("Airflow did not increase the capture attempt")
    return {"run_id": run_id, "initial_state": first[0], "completed_attempt": final[1]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=PROJECT / "artifacts" / "live-e2e.json")
    args = parser.parse_args()
    target = "commerceflow-cdc-check-" + secrets.token_hex(5)
    database_port, airflow_port = free_ports()
    secret = secrets.token_hex(24)
    source_secret, replication_secret = secrets.token_hex(24), secrets.token_hex(24)
    environment = dict(
        os.environ,
        POSTGRES_PASSWORD=secret,
        POSTGRES_PORT=str(database_port),
        AIRFLOW_PORT=str(airflow_port),
        CF_SOURCE_DB_PASSWORD=source_secret,
        CF_REPLICATION_PASSWORD=replication_secret,
        CF_CDC_SCHEDULE="@once",
        CF_CDC_START_PAUSED="true",
        CF_CONNECT_READY_SECONDS="25",
        CF_CDC_RETRY_SECONDS="20",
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

    def redact(message):
        for value in (secret, source_secret, replication_secret):
            message = message.replace(value, "[redacted]")
        return message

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
        for line in redact(result.stdout).splitlines():
            if not line.startswith(RESULT):
                print(line, flush=True)
        if result.returncode:
            print(redact(result.stderr), file=sys.stderr)
            return 1
        evidence = next(
            line[len(RESULT) :] for line in result.stdout.splitlines() if line.startswith(RESULT)
        )
        report = json.loads(evidence)
        report["automatic_retry"] = verify_retry(run)
        report["warehouse_restore"] = verify_recovery(compose, environment=environment)
        report["airflow_runs"][report["automatic_retry"]["run_id"]] = "success"
        print(RESULT + json.dumps(report), flush=True)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        return 0
    except (subprocess.SubprocessError, OSError, StopIteration, RuntimeError, ValueError) as error:
        print(f"Live verification failed: {redact(str(error))}", file=sys.stderr)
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
        print(redact(diagnostics.stdout), file=sys.stderr, end="")
        return 1
    finally:
        run("down", "--volumes", "--remove-orphans", timeout=95)


if __name__ == "__main__":
    raise SystemExit(main())
