"""Airflow orchestration for a bounded CommerceFlow CDC batch."""

import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

PROJECT = Path(__file__).resolve().parents[1]
WORKER = PROJECT / ".venv" / "bin"


def run_python(*args):
    subprocess.run([str(WORKER / "python"), "-m", *args], cwd=PROJECT, check=True)


@dag(
    dag_id="commerceflow_cdc",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=4)},
    tags=["commerceflow", "cdc"],
)
def commerceflow_cdc():
    @task
    def capture_changes():
        run_python("commerceflow.live", "bootstrap")
        run_python("commerceflow.live", "load")

    @task
    def validate_warehouse():
        run_python("commerceflow.live", "validate")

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

    capture_changes() >> validate_warehouse() >> build_dbt()


commerceflow_cdc()
