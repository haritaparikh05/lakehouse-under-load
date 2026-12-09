# Step 9, Parquet leg: no test exists, and that's the result

The Delta and Iceberg legs of Step 9 each built a correction-MERGE sink plus a
compaction loop, ran them concurrently with ingestion, and captured real
optimistic-concurrency conflicts that recovered cleanly via retry. There is no
equivalent script for plain partitioned Parquet, and there cannot be one --
not because it wasn't built, but because the primitive the whole test depends
on doesn't exist for Parquet.

Confirmed against Spark's own docs and SQL reference:

- Spark Structured Streaming's file sink for Parquet supports `outputMode`
  `"append"` only. There is no `"update"` mode for file sinks (that only
  exists for sinks that support upserts, like foreachBatch-driven ones).
- There is no `MERGE INTO`, `UPDATE`, or `DELETE` DML for a plain Parquet
  table in Spark SQL. Parquet is a file format, not a table format -- it has
  no transaction log, no row identity, and no mechanism to atomically replace
  or remove rows within a file.
- Without MERGE or DELETE, there is nothing for a correction event to target.
  The `BidCorrection` events this project generates (update price / retract a
  bid) have no operation they could even attempt against a Parquet sink.
- Without row-level writes, there is also nothing for a concurrent compaction
  job to conflict with in the way Delta's OPTIMIZE or Iceberg's
  rewrite_data_files did -- the conflict surface Step 9 is testing (a
  compaction rewrite racing a row-level mutation) requires row-level
  mutation to exist in the first place.

So the Parquet "result" for Step 9 is structural, not empirical: Delta and
Iceberg both provide real ACID guarantees that this project could stress and
observe failing/recovering under concurrency; Parquet provides no such
guarantee to test, because it provides no such operation at all. This is
consistent with Step 8's finding (Parquet showed no inconsistency there
because the append-only workload never needed atomic multi-file commits) --
here the gap is sharper: there's no code path to even write.
