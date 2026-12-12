"""Airflow orchestration for a bounded CommerceFlow CDC batch."""

import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

PROJECT = Path(__file__).resolve().parents[1]
WORKER = PROJECT / ".venv" / "bin"


def run_python(*args):
    subprocess.run([str(WORKER / "python"), "-m", *args], cwd=PROJECT, check=True)


def record_failure(context):
    run_python("commerceflow.operations", "failure", "--run-id", context["run_id"])


@dag(
    dag_id="commerceflow_cdc",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=os.getenv("CF_CDC_SCHEDULE") or None,
    catchup=False,
    is_paused_upon_creation=os.getenv("CF_CDC_START_PAUSED", "false") == "true",
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=4)},
    on_failure_callback=record_failure,
    tags=["commerceflow", "cdc"],
)
def commerceflow_cdc():
    @task(
        retries=2,
        retry_delay=timedelta(seconds=int(os.getenv("CF_CDC_RETRY_SECONDS", "30"))),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    def capture_changes():
        run_python("commerceflow.live", "bootstrap")
        run_python("commerceflow.live", "load")

    @task
    def monitor_cdc():
        run_python(
            "commerceflow.operations", "monitor", "--run-id", get_current_context()["run_id"]
        )

    @task
    def validate_warehouse():
        run_python("commerceflow.live", "validate", "--allow-empty")

    @task
    def build_dbt():
        subprocess.run(
            [
                str(WORKER / "dbt"),
                "--no-send-anonymous-usage-stats",
                "build",
                "--project-dir",
                str(PROJECT / "dbt"),
                "--profiles-dir",
                str(PROJECT / "dbt"),
            ],
            cwd=PROJECT,
            check=True,
        )

    capture_changes() >> monitor_cdc() >> validate_warehouse() >> build_dbt()


commerceflow_cdc()
