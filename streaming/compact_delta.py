"""
Step 9, Delta leg: repeatedly run OPTIMIZE against the same table that
sink_delta.py is ingesting into and sink_delta_corrections.py is MERGE-ing
into, concurrently with both. This is the other half of the race the
stack-decisions memory called out: compaction rewriting data files while
a MERGE is updating/deleting rows in those same files.

Delta's OPTIMIZE commit can itself hit a concurrent-write conflict here,
same as MERGE can -- so this retries on conflict too, and logs every one,
rather than treating a failed OPTIMIZE attempt as fatal.

Run with:
    python -m streaming.compact_delta --duration 90 --interval 20
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable

from streaming.spark_session import get_spark_session

TABLE_PATH = "./warehouse/delta/bid"
MAX_RETRIES_PER_RUN = 5


def run_optimize_with_retry(spark, run_number: int) -> dict:
    attempt = 0
    conflicts = 0
    start = time.monotonic()
    while True:
        try:
            # SQL's path-based form (OPTIMIZE delta.`<path>`) failed to
            # resolve this relative path with TABLE_OR_VIEW_NOT_FOUND, even
            # though the identical path resolves fine via DeltaTable.forPath
            # elsewhere in this project (sink_delta_corrections.py). Using
            # the Python API instead, which is the documented alternative
            # and avoids that SQL resolution path entirely.
            DeltaTable.forPath(spark, TABLE_PATH).optimize().executeCompaction()
            success = True
            break
        except Exception as exc:  # noqa: BLE001 -- deliberately capturing OCC conflicts as data
            conflicts += 1
            attempt += 1
            print(
                f"[compact-delta] run {run_number}: conflict on attempt {attempt}: "
                f"{type(exc).__name__}: {exc}"
            )
            if attempt >= MAX_RETRIES_PER_RUN:
                print(f"[compact-delta] run {run_number}: giving up after {attempt} attempts")
                success = False
                break
            time.sleep(0.5 * attempt)
    duration = time.monotonic() - start
    print(f"[compact-delta] run {run_number}: success={success}, conflicts={conflicts}, {duration:.1f}s")
    return {"run": run_number, "success": success, "conflicts_hit": conflicts, "duration_sec": round(duration, 1)}


def main(duration_seconds: float, interval_seconds: float):
    run_started = datetime.now(timezone.utc)
    spark = get_spark_session("compact-delta")

    print(f"[compact-delta] running OPTIMIZE every {interval_seconds:.0f}s for {duration_seconds:.0f}s...")
    runs = []
    run_number = 0
    start = time.monotonic()
    while time.monotonic() - start < duration_seconds:
        run_number += 1
        runs.append(run_optimize_with_retry(spark, run_number))
        remaining = duration_seconds - (time.monotonic() - start)
        if remaining <= 0:
            break
        time.sleep(min(interval_seconds, remaining))

    total_conflicts = sum(r["conflicts_hit"] for r in runs)
    failed_runs = sum(1 for r in runs if not r["success"])
    print("---- compact-delta summary ----")
    print(f"optimize runs: {len(runs)}")
    print(f"total conflicts hit: {total_conflicts}")
    print(f"runs that never succeeded: {failed_runs}")

    result = {
        "job": "compact_delta",
        "run_started_utc": run_started.isoformat(),
        "duration_seconds": duration_seconds,
        "interval_seconds": interval_seconds,
        "optimize_runs": len(runs),
        "total_conflicts_hit": total_conflicts,
        "failed_runs": failed_runs,
        "runs": runs,
    }
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    out_path = results_dir / f"compact_delta_{run_started.strftime('%Y%m%dT%H%M%SZ')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[compact-delta] results written to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=90.0)
    parser.add_argument("--interval", type=float, default=20.0)
    args = parser.parse_args()
    main(args.duration, args.interval)
