"""Create a warehouse archive and verify it in a fresh scratch database."""

import argparse
import hashlib
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from uuid import uuid4

PROJECT = Path(__file__).resolve().parents[1]
SNAPSHOT = """
SELECT json_build_object(
    'events', (SELECT count(*) FROM bronze.events),
    'orders', (SELECT count(*) FROM silver.orders),
    'paid_cents', (SELECT coalesce(sum(gross_cents),0)::text FROM analytics.daily_sales),
    'sales_hash', (
        SELECT md5(coalesce(string_agg(to_jsonb(s)::text, '|' ORDER BY sales_day,region), ''))
        FROM analytics.daily_sales AS s
    ),
    'next_offset', (SELECT max(next_offset) FROM bronze.cdc_checkpoint)
)
"""


def verify_recovery(compose, *, environment=None, archive_output=None):
    def execute(*args, **kwargs):
        return subprocess.run(
            [*compose, "exec", "-T", "postgres", *args],
            cwd=PROJECT,
            env=environment,
            check=True,
            timeout=90,
            **kwargs,
        )

    def snapshot(database):
        result = execute(
            "psql",
            "-X",
            "-qAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "commerceflow",
            "-d",
            database,
            "-c",
            SNAPSHOT,
            stdout=subprocess.PIPE,
            text=True,
        )
        return json.loads(result.stdout)

    restore_target = "cf_restore_" + uuid4().hex
    with tempfile.TemporaryDirectory(prefix="commerceflow-recovery-") as directory:
        archive = Path(directory) / "warehouse.dump"
        expected = snapshot("commerceflow")
        with archive.open("wb") as output:
            execute("pg_dump", "-U", "commerceflow", "-Fc", "commerceflow", stdout=output)
        execute("createdb", "-U", "commerceflow", restore_target)
        try:
            with archive.open("rb") as backup:
                execute(
                    "pg_restore",
                    "-U",
                    "commerceflow",
                    "--exit-on-error",
                    "--no-owner",
                    "--no-privileges",
                    "-d",
                    restore_target,
                    stdin=backup,
                )
            restored = snapshot(restore_target)
            if restored != expected or snapshot("commerceflow") != expected:
                raise RuntimeError("Warehouse restore totals or checkpoint differ from the source")
        finally:
            execute("dropdb", "-U", "commerceflow", restore_target)
        with archive.open("rb") as backup:
            checksum = hashlib.file_digest(backup, "sha256").hexdigest()
        if archive_output is not None:
            archive_output.parent.mkdir(parents=True, exist_ok=True)
            with archive.open("rb") as source, archive_output.open("xb") as target:
                shutil.copyfileobj(source, target)
        return {
            "restored": True,
            "archive_bytes": archive.stat().st_size,
            "archive_sha256": checksum,
            "warehouse": restored,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Keep the verified archive at this new path")
    args = parser.parse_args()
    report = verify_recovery(
        ["docker", "compose", "-f", "compose.yaml", "-f", "compose.live.yaml", "--profile", "live"],
        archive_output=args.archive,
    )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
