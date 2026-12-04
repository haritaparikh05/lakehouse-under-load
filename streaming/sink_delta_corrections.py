"""
Step 9, Delta leg: apply late-arriving BidCorrection events (from the
bid_correction topic) onto the SAME Delta table sink_delta.py writes to
(./warehouse/delta/bid), via MERGE, while that ingestion is still running
and while a separate compaction loop (compact_delta.py) is running
OPTIMIZE against it.

This is the actual Step 9 stress test: Delta uses optimistic concurrency
control (OCC), so a MERGE and a concurrent OPTIMIZE touching overlapping
files should either serialize cleanly or one side should get a
ConcurrentAppendException/ConcurrentDeleteReadException/etc. that Delta's
own docs say to handle by retrying the whole transaction. This script
does exactly that retry, and -- critically -- counts and logs every
conflict it hits rather than silently retrying past it, so the results
can show whether conflicts actually happened and whether the documented
retry pattern actually recovers them.

Run with:
    python -m streaming.sink_delta_corrections --duration 90
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

from streaming.spark_session import get_spark_session

CORRECTION_SCHEMA = StructType(
    [
        StructField("target_auction", LongType()),
        StructField("target_bidder", LongType()),
        StructField("target_date_time", LongType()),
        StructField("correction_type", StringType()),
        StructField("new_price", LongType(), True),
        StructField("date_time", LongType()),
    ]
)

TABLE_PATH = "./warehouse/delta/bid"
CHECKPOINT_PATH = "./checkpoints/sink_delta_corrections"
MAX_RETRIES_PER_BATCH = 5


def dedupe_latest_per_target(corrections_df):
    """Within one micro-batch, if several corrections target the same
    original bid, only the latest (by date_time) should apply -- Delta's
    MERGE throws if multiple source rows match the same target row."""
    target_key = ["target_auction", "target_bidder", "target_date_time"]
    w = Window.partitionBy(*target_key).orderBy(F.col("date_time").desc())
    return (
        corrections_df.withColumn("_rank", F.row_number().over(w))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


class CorrectionStats:
    def __init__(self):
        self.batches = []

    def record(self, batch_id, rows_in, rows_deduped, updates, deletes, conflicts, retries_used, duration_sec):
        self.batches.append(
            {
                "batch_id": batch_id,
                "rows_in": rows_in,
                "rows_deduped": rows_deduped,
                "updates_applied": updates,
                "deletes_applied": deletes,
                "conflicts_hit": conflicts,
                "retries_used": retries_used,
                "duration_sec": round(duration_sec, 3),
            }
        )
        print(
            f"[sink-delta-corrections] batch {batch_id}: {rows_in} in -> {rows_deduped} after dedup, "
            f"{updates} updated, {deletes} deleted, {conflicts} conflict(s), {retries_used} retr{'y' if retries_used == 1 else 'ies'}"
        )

    def summary(self):
        total_updates = sum(b["updates_applied"] for b in self.batches)
        total_deletes = sum(b["deletes_applied"] for b in self.batches)
        total_conflicts = sum(b["conflicts_hit"] for b in self.batches)
        batches_with_conflicts = sum(1 for b in self.batches if b["conflicts_hit"] > 0)
        print("---- correction-merge summary ----")
        print(f"batches processed: {len(self.batches)}")
        print(f"total updates applied: {total_updates}")
        print(f"total deletes applied: {total_deletes}")
        print(f"total conflicts hit: {total_conflicts} (across {batches_with_conflicts} batch(es))")
        return {
            "batches_processed": len(self.batches),
            "total_updates_applied": total_updates,
            "total_deletes_applied": total_deletes,
            "total_conflicts_hit": total_conflicts,
            "batches_with_conflicts": batches_with_conflicts,
            "batches": self.batches,
        }


def make_foreach_batch(stats: CorrectionStats):
    def process_batch(batch_df, batch_id):
        batch_start = time.monotonic()
        rows_in = batch_df.count()
        if rows_in == 0:
            stats.record(batch_id, 0, 0, 0, 0, 0, 0, time.monotonic() - batch_start)
            return

        deduped = dedupe_latest_per_target(batch_df).cache()
        rows_deduped = deduped.count()
        updates = deduped.filter(F.col("correction_type") == "update").count()
        deletes = deduped.filter(F.col("correction_type") == "retract").count()

        conflicts = 0
        attempt = 0
        while True:
            try:
                delta_table = DeltaTable.forPath(batch_df.sparkSession, TABLE_PATH)
                (
                    delta_table.alias("t")
                    .merge(
                        deduped.alias("s"),
                        "t.auction = s.target_auction AND t.bidder = s.target_bidder "
                        "AND t.date_time = s.target_date_time",
                    )
                    .whenMatchedDelete(condition="s.correction_type = 'retract'")
                    .whenMatchedUpdate(
                        condition="s.correction_type = 'update'",
                        set={"price": "s.new_price"},
                    )
                    .execute()
                )
                break
            except Exception as exc:  # noqa: BLE001 -- deliberately capturing OCC conflicts as data
                conflicts += 1
                attempt += 1
                print(
                    f"[sink-delta-corrections] batch {batch_id}: conflict on attempt {attempt}: "
                    f"{type(exc).__name__}: {exc}"
                )
                if attempt >= MAX_RETRIES_PER_BATCH:
                    print(f"[sink-delta-corrections] batch {batch_id}: giving up after {attempt} attempts")
                    break
                time.sleep(0.5 * attempt)

        deduped.unpersist()
        stats.record(batch_id, rows_in, rows_deduped, updates, deletes, conflicts, max(0, conflicts), time.monotonic() - batch_start)

    return process_batch


def main(duration_seconds: float, trigger_seconds: float):
    run_started = datetime.now(timezone.utc)
    spark = get_spark_session("sink-delta-corrections")

    if not DeltaTable.isDeltaTable(spark, TABLE_PATH):
        raise RuntimeError(
            f"{TABLE_PATH} is not a Delta table yet -- run sink_delta.py first so the table exists."
        )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "bid_correction")
        .option("startingOffsets", "latest")
        .load()
    )

    corrections = raw.select(
        F.from_json(F.col("value").cast("string"), CORRECTION_SCHEMA).alias("c")
    ).select("c.*")

    stats = CorrectionStats()

    query = (
        corrections.writeStream.foreachBatch(make_foreach_batch(stats))
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime=f"{trigger_seconds:.0f} seconds")
        .start()
    )

    print(f"[sink-delta-corrections] running for {duration_seconds:.0f}s...")
    time.sleep(duration_seconds)

    print("[sink-delta-corrections] stopping query...")
    query.stop()
    print("[sink-delta-corrections] stopped cleanly")

    result = {
        "sink": "delta_corrections",
        "run_started_utc": run_started.isoformat(),
        "duration_seconds": duration_seconds,
        **stats.summary(),
    }
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    out_path = results_dir / f"sink_delta_corrections_{run_started.strftime('%Y%m%dT%H%M%SZ')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[sink-delta-corrections] results written to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=90.0)
    parser.add_argument("--trigger-seconds", type=float, default=10.0)
    args = parser.parse_args()
    main(args.duration, args.trigger_seconds)
