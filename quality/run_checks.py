"""
Step 10: run the data-quality check suite against the bid table in one
of the three formats and write a results JSON, same pattern as every
other step's results file.

Only `bid` is checked -- it's the only table actually materialized in
all three formats; person/auction only ever exist as Kafka records
consumed on the fly by the query scripts, never sinked anywhere.

Run with:
    python -m quality.run_checks --format delta
    python -m quality.run_checks --format iceberg
    python -m quality.run_checks --format parquet
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from streaming.spark_session import get_spark_session
from quality.checks import check_not_null, check_positive, check_unique

REQUIRED_COLUMNS = ["auction", "bidder", "price", "date_time"]
UNIQUE_KEY_COLUMNS = ["auction", "bidder", "date_time"]

TABLE_PATHS = {
    "delta": "./warehouse/delta/bid",
    "parquet": "./warehouse/parquet/bid",
}
ICEBERG_TABLE = "local.db.bid"


def load_table(spark, fmt: str):
    if fmt == "delta":
        return spark.read.format("delta").load(TABLE_PATHS["delta"])
    if fmt == "parquet":
        return spark.read.parquet(TABLE_PATHS["parquet"])
    if fmt == "iceberg":
        # Spark's catalog cache can otherwise serve a stale snapshot --
        # see project memory on Iceberg catalog caching.
        spark.sql(f"REFRESH TABLE {ICEBERG_TABLE}")
        return spark.table(ICEBERG_TABLE)
    raise ValueError(f"unknown format: {fmt}")


def main(fmt: str):
    run_started = datetime.now(timezone.utc)
    spark = get_spark_session(f"data-quality-{fmt}")

    df = load_table(spark, fmt)
    row_count = df.count()
    print(f"[data-quality] {fmt}: checking {row_count} rows...")

    checks = [
        check_not_null(df, REQUIRED_COLUMNS),
        check_positive(df, "price"),
        check_unique(df, UNIQUE_KEY_COLUMNS),
    ]

    for result in checks:
        status = "PASS" if result["passed"] else "FAIL"
        print(f"[data-quality] {fmt}: {result['check']} -- {status} ({result['violation_count']} violation(s))")

    all_passed = all(r["passed"] for r in checks)
    print(f"---- data-quality summary ({fmt}) ----")
    print(f"row count: {row_count}")
    print(f"checks passed: {sum(r['passed'] for r in checks)}/{len(checks)}")

    result = {
        "format": fmt,
        "run_started_utc": run_started.isoformat(),
        "row_count": row_count,
        "all_passed": all_passed,
        "checks": checks,
    }
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    out_path = results_dir / f"data_quality_{fmt}_{run_started.strftime('%Y%m%dT%H%M%SZ')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2, default=str)
    print(f"[data-quality] results written to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", choices=["delta", "iceberg", "parquet"], required=True)
    args = parser.parse_args()
    main(args.format)
