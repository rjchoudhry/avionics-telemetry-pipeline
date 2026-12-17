import argparse
import os
import subprocess
import sys
import time
from datetime import datetime, timezone


def run_step(
    name: str,
    cmd: list[str],
    env: dict[str, str],
    retries: int = 2,
    backoff_sec: float = 3.0,
) -> None:
    start = time.perf_counter()
    print(f"\n=== [{name}] Starting ===")
    print("CMD:", " ".join(cmd))

    for attempt in range(1, retries + 1):
        try:
            subprocess.run(cmd, env=env, check=True)
            elapsed = time.perf_counter() - start
            print(f"=== [{name}] Succeeded in {elapsed:.1f}s ===")
            return
        except subprocess.CalledProcessError as exc:
            elapsed = time.perf_counter() - start
            print(f"=== [{name}] Attempt {attempt}/{retries} failed (exit={exc.returncode}) after {elapsed:.1f}s ===")
            if attempt == retries:
                raise
            sleep_for = backoff_sec * attempt
            print(f"Retrying in {sleep_for:.1f}s...")
            time.sleep(sleep_for)


def main() -> int:
    parser = argparse.ArgumentParser(description="Orchestrate Avionics Telemetry Bronze -> Silver -> GCS/BQ -> Gold")
    parser.add_argument("--ingest-date", default="2026-12-14", help="Target partition date (YYYY-MM-DD)")
    parser.add_argument(
        "--project",
        default=os.getenv("GCP_PROJECT_ID", "your-gcp-project"),
        help="GCP project ID (or set GCP_PROJECT_ID env var)",
    )
    parser.add_argument(
        "--location",
        default=os.getenv("BQ_LOCATION", "us-west1"),
        help="BigQuery dataset location (or set BQ_LOCATION env var)",
    )
    parser.add_argument("--gold-sql", default="sql/build_gold.sql", help="Path to Gold SQL script")
    parser.add_argument(
        "--skip-silver-sync",
        action="store_true",
        help="Skip Silver transform/BQ load and only run Gold SQL",
    )
    args = parser.parse_args()

    run_started_utc = datetime.now(timezone.utc).isoformat()
    print(f"Pipeline run started at {run_started_utc} | ingest_date={args.ingest_date}")

    env = os.environ.copy()
    env["PYTHONPATH"] = "."
    env["SYNC_TO_BQ"] = "1"
    env["INGEST_DATE"] = args.ingest_date
    env["GCP_PROJECT_ID"] = args.project
    env["BQ_LOCATION"] = args.location

    if not args.skip_silver_sync:
        run_step(
            name="bronze_to_silver_and_bq_load",
            cmd=[sys.executable, "transform_silver.py"],
            env=env,
            retries=2,
        )

    gold_start = time.perf_counter()
    print(f"\n=== [gold_sql_execution] Running {args.gold_sql} ===")
    with open(args.gold_sql, "r", encoding="utf-8") as f:
        sql_text = f.read().replace("${GCP_PROJECT_ID}", args.project)

    for attempt in range(1, 3):
        try:
            subprocess.run(
                [
                    "bq",
                    "query",
                    f"--project_id={args.project}",
                    f"--location={args.location}",
                    "--use_legacy_sql=false",
                ],
                input=sql_text,
                text=True,
                env=env,
                check=True,
            )
            print(f"=== [gold_sql_execution] Succeeded in {time.perf_counter() - gold_start:.1f}s ===")
            break
        except subprocess.CalledProcessError as exc:
            print(f"=== [gold_sql_execution] Attempt {attempt}/2 failed (exit={exc.returncode}) ===")
            if attempt == 2:
                raise
            time.sleep(3.0 * attempt)

    print("\nPipeline completed cleanly.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
