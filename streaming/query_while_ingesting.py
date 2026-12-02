"""
Step 8: repeatedly query a table while a separate sink script is actively
writing to it, to observe whether each format gives a consistent read
during concurrent writes.

This is a deliberate test of something Delta and Iceberg specifically
promise over plain Parquet: ACID snapshot isolation, meaning a reader
always sees either the state before a commit or the state after it, never
a partial/in-progress write. Parquet has no such mechanism -- there is no
atomic commit, so a concurrent reader could in principle see an
inconsistent file listing while a writer is mid-write.

Run this in its own terminal/process WHILE one of the sink scripts
(sink_parquet.py / sink_delta.py / sink_iceberg.py) is actively running
against the same table, so the read and the write genuinely overlap.

Run with:
    python -m streaming.query_while_ingesting --format delta --duration 90 --interval 5
    python -m streaming.query_while_ingesting --format iceberg --duration 90 --interval 5
    python -m streaming.query_while_ingesting --format parquet --duration 90 --interval 5
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from streaming.spark_session import get_spark_session

PARQUET_PATH = "./warehouse/parquet/bid"
DELTA_PATH = "./warehouse/delta/bid"
ICEBERG_TABLE = "local.db.bid"


def read_count(spark, fmt: str) -> int:
    if fmt == "parquet":
        return spark.read.parquet(PARQUET_PATH).count()
    if fmt == "delta":
        return spark.read.format("delta").load(DELTA_PATH).count()
    if fmt == "iceberg":
        # Iceberg's Spark catalog caches resolved table/snapshot metadata
        # (default 30s TTL, confirmed in Iceberg's own spark-configuration
        # docs). A long-lived session reading the same catalog table
        # repeatedly can see a stale snapshot; REFRESH TABLE forces Spark
        # to drop that cached entry before each read. See memory note.
        spark.sql(f"REFRESH TABLE {ICEBERG_TABLE}")
        return spark.table(ICEBERG_TABLE).count()
    raise ValueError(f"unknown format: {fmt}")


def main(fmt: str, duration_seconds: float, interval_seconds: float):
    run_started = datetime.now(timezone.utc)
    spark = get_spark_session(f"query-while-ingesting-{fmt}")

    print(f"[query-while-ingesting] querying {fmt} every {interval_seconds:.0f}s for {duration_seconds:.0f}s...")

    observations = []
    start = time.monotonic()
    while time.monotonic() - start < duration_seconds:
        query_start = time.monotonic()
        try:
            count = read_count(spark, fmt)
            error = None
        except Exception as exc:  # noqa: BLE001 -- deliberately capturing any read failure as data
            count = None
            error = f"{type(exc).__name__}: {exc}"
        latency_sec = time.monotonic() - query_start

        obs = {
            "elapsed_sec": round(time.monotonic() - start, 1),
            "count": count,
            "latency_sec": round(latency_sec, 3),
            "error": error,
        }
        observations.append(obs)
        if error:
            print(f"[query-while-ingesting] t={obs['elapsed_sec']:.1f}s FAILED in {latency_sec:.2f}s: {error}")
        else:
            print(f"[query-while-ingesting] t={obs['elapsed_sec']:.1f}s count={count} latency={latency_sec:.2f}s")

        sleep_for = interval_seconds - (time.monotonic() - query_start)
        if sleep_for > 0:
            time.sleep(sleep_for)

    counts_seen = [o["count"] for o in observations if o["count"] is not None]
    failures = [o for o in observations if o["error"] is not None]
    monotonic_violation = any(
        counts_seen[i] > counts_seen[i + 1] for i in range(len(counts_seen) - 1)
    )

    print("---- query-while-ingesting summary ----")
    print(f"format: {fmt}")
    print(f"observations: {len(observations)}")
    print(f"failures: {len(failures)}")
    print(f"count ever decreased between queries: {monotonic_violation}")
    if counts_seen:
        print(f"count range seen: {counts_seen[0]} -> {counts_seen[-1]}")

    result = {
        "format": fmt,
        "run_started_utc": run_started.isoformat(),
        "duration_seconds": duration_seconds,
        "interval_seconds": interval_seconds,
        "observations": observations,
        "num_observations": len(observations),
        "num_failures": len(failures),
        "count_ever_decreased": monotonic_violation,
    }
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    out_path = results_dir / f"query_while_ingesting_{fmt}_{run_started.strftime('%Y%m%dT%H%M%SZ')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[query-while-ingesting] results written to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["parquet", "delta", "iceberg"])
    parser.add_argument("--duration", type=float, default=90.0)
    parser.add_argument("--interval", type=float, default=5.0)
    args = parser.parse_args()
    main(args.format, args.duration, args.interval)
