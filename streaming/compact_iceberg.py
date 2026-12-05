"""
Step 9, Iceberg leg: repeatedly run Iceberg's rewrite_data_files
compaction procedure against the same table that sink_iceberg.py is
ingesting into and sink_iceberg_corrections.py is MERGE-ing into,
concurrently with both -- the Iceberg-side half of the same race
compact_delta.py tests for Delta.

Iceberg has no bare OPTIMIZE statement outside Databricks' proprietary
Delta extension; the vendor-neutral mechanism, confirmed against
Iceberg's own Spark procedures docs, is the system.rewrite_data_files
stored procedure, called via CALL <catalog>.system.rewrite_data_files(...).

Like Delta's OPTIMIZE, this can itself lose a commit race against a
concurrent MERGE or append -- Iceberg's optimistic concurrency throws a
CommitFailedException in that case, which this retries on, logging every
conflict rather than treating one failed attempt as fatal.

Run with:
    python -m streaming.compact_iceberg --duration 90 --interval 20
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from streaming.spark_session import get_spark_session

TABLE_IDENTIFIER = "db.bid"
MAX_RETRIES_PER_RUN = 5


def run_rewrite_with_retry(spark, run_number: int) -> dict:
    attempt = 0
    conflicts = 0
    start = time.monotonic()
    while True:
        try:
            spark.sql(f"CALL local.system.rewrite_data_files(table => '{TABLE_IDENTIFIER}')")
            success = True
            break
        except Exception as exc:  # noqa: BLE001 -- deliberately capturing OCC conflicts as data
            conflicts += 1
            attempt += 1
            print(
                f"[compact-iceberg] run {run_number}: conflict on attempt {attempt}: "
                f"{type(exc).__name__}: {exc}"
            )
            if attempt >= MAX_RETRIES_PER_RUN:
                print(f"[compact-iceberg] run {run_number}: giving up after {attempt} attempts")
                success = False
                break
            time.sleep(0.5 * attempt)
    duration = time.monotonic() - start
    print(f"[compact-iceberg] run {run_number}: success={success}, conflicts={conflicts}, {duration:.1f}s")
    return {"run": run_number, "success": success, "conflicts_hit": conflicts, "duration_sec": round(duration, 1)}


def main(duration_seconds: float, interval_seconds: float):
    run_started = datetime.now(timezone.utc)
    spark = get_spark_session("compact-iceberg")

    print(f"[compact-iceberg] running rewrite_data_files every {interval_seconds:.0f}s for {duration_seconds:.0f}s...")
    runs = []
    run_number = 0
    start = time.monotonic()
    while time.monotonic() - start < duration_seconds:
        run_number += 1
        runs.append(run_rewrite_with_retry(spark, run_number))
        remaining = duration_seconds - (time.monotonic() - start)
        if remaining <= 0:
            break
        time.sleep(min(interval_seconds, remaining))

    total_conflicts = sum(r["conflicts_hit"] for r in runs)
    failed_runs = sum(1 for r in runs if not r["success"])
    print("---- compact-iceberg summary ----")
    print(f"rewrite runs: {len(runs)}")
    print(f"total conflicts hit: {total_conflicts}")
    print(f"runs that never succeeded: {failed_runs}")

    result = {
        "job": "compact_iceberg",
        "run_started_utc": run_started.isoformat(),
        "duration_seconds": duration_seconds,
        "interval_seconds": interval_seconds,
        "rewrite_runs": len(runs),
        "total_conflicts_hit": total_conflicts,
        "failed_runs": failed_runs,
        "runs": runs,
    }
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    out_path = results_dir / f"compact_iceberg_{run_started.strftime('%Y%m%dT%H%M%SZ')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[compact-iceberg] results written to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=90.0)
    parser.add_argument("--interval", type=float, default=20.0)
    args = parser.parse_args()
    main(args.duration, args.interval)
