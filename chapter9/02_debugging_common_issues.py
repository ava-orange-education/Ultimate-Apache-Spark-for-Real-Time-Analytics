# ============================================================================
# Debugging Common Issues in Streaming Pipelines
# ============================================================================
# This example demonstrates systematic approaches to diagnosing and
# resolving the four core failure categories in Structured Streaming:
#
#   1. Latency (Lag)         — processing rate < input rate
#   2. Stability (OOM)       — unbounded state / driver collection
#   3. Correctness (Poison)  — malformed records crashing the parser
#   4. Liveness (Zombie)     — query appears running but is stuck
#
# Each section includes both the PROBLEM pattern and the FIX pattern,
# allowing readers to see the contrast side by side.
#
# PREREQUISITES:
#   - PySpark 3.4+ / Databricks Runtime 13.3 LTS or later
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col, from_json, window, count, lit, current_timestamp,
    expr, when, sum as _sum
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, IntegerType
)
import json
import os
import shutil
import time

# ============================================================================
# Spark Session
# ============================================================================
spark = SparkSession.builder \
    .appName("Ch9_DebuggingCommonIssues") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Debugging Helper: Lag Detection Listener
# ============================================================================
# This listener tracks consecutive lagging batches and emits warnings
# when the pipeline is falling behind — a systematic approach to
# diagnosing the "Lagging Consumer" problem.
# ============================================================================

class LagDetectionListener(StreamingQueryListener):
    """
    Detects sustained lag by counting consecutive batches where
    processing rate is below input rate.
    """

    def __init__(self, lag_threshold_batches=3):
        self.consecutive_lag_count = 0
        self.lag_threshold = lag_threshold_batches

    def onQueryStarted(self, event):
        print(f"[LAG-DETECT] Query started: {event.name} (id={event.id})")
        self.consecutive_lag_count = 0

    def onQueryProgress(self, event):
        progress = event.progress
        input_rate = progress.inputRowsPerSecond
        process_rate = progress.processedRowsPerSecond
        batch_id = progress.batchId

        if input_rate > 0 and process_rate > 0:
            if process_rate < input_rate * 0.9:
                self.consecutive_lag_count += 1
                print(f"[LAG-DETECT] Batch {batch_id}: LAGGING "
                      f"({process_rate:.0f} < {input_rate:.0f} rows/s) "
                      f"— consecutive lag count: {self.consecutive_lag_count}")

                if self.consecutive_lag_count >= self.lag_threshold:
                    print(f"  ‼ ALERT: Pipeline has been lagging for "
                          f"{self.consecutive_lag_count} consecutive batches!")
                    print(f"  → Diagnosis steps:")
                    print(f"    1. Check CPU utilization on executors")
                    print(f"    2. Look for task skew in Spark UI Stage Details")
                    print(f"    3. Inspect durations.addBatch for sink bottleneck")
                    print(f"    4. Consider: more executors, rate limits, "
                          f"or repartitioning")
            else:
                self.consecutive_lag_count = 0
                print(f"[LAG-DETECT] Batch {batch_id}: Healthy "
                      f"({process_rate:.0f} >= {input_rate:.0f} rows/s)")

    def onQueryTerminated(self, event):
        if event.exception:
            print(f"[LAG-DETECT] Query CRASHED: {event.exception}")
        else:
            print(f"[LAG-DETECT] Query stopped gracefully.")


lag_listener = LagDetectionListener(lag_threshold_batches=3)
spark.streams.addListener(lag_listener)

# ============================================================================
# Section 1: Diagnosing Lag with Source Rate Limits
# ============================================================================
# PROBLEM: The source produces data faster than the cluster can process.
# FIX:     Apply source rate limits to prevent reading too fast.
#
# For Kafka: maxOffsetsPerTrigger
# For Files: maxFilesPerTrigger, maxBytesPerTrigger
# ============================================================================

print("\n" + "="*60)
print("Section 1: Source Rate Limiting")
print("="*60)

rate_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 200) \
    .option("numPartitions", 4) \
    .load()

# Simulate processing with some transformation
processed = rate_stream.select(
    col("timestamp").alias("event_time"),
    (col("value") % 10).alias("device_id"),
    (col("value") * 0.99).cast("double").alias("reading")
)

checkpoint_dir_1 = "/tmp/ch9_debug_lag_checkpoint"
if os.path.exists(checkpoint_dir_1):
    shutil.rmtree(checkpoint_dir_1)

query_lag = processed.writeStream \
    .queryName("ch9_lag_diagnosis") \
    .format("memory") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir_1) \
    .trigger(processingTime="5 seconds") \
    .start()

# Let a few batches run so the listener can report
time.sleep(20)

# Inspect lastProgress for duration breakdown
lp = query_lag.lastProgress
if lp:
    print("\n[DIAGNOSIS] Last batch duration breakdown:")
    durations = lp.get("durationMs", {})
    for phase, ms in durations.items():
        print(f"  {phase:20s}: {ms} ms")
    # If addBatch dominates → sink bottleneck
    # If getEndOffset/getBatch dominates → source bottleneck
    # If queryPlanning is high → complex plan / many partitions

query_lag.stop()
print("[INFO] Lag diagnosis query stopped.\n")

# ============================================================================
# Section 2: Handling Poison Pills (Bad Records)
# ============================================================================
# PROBLEM: Malformed records cause repeated parse failures, crashing
#          the pipeline in a restart loop.
# FIX:     Use permissive mode with a corrupt record column, or
#          DROPMALFORMED mode to skip bad records entirely.
# ============================================================================

print("="*60)
print("Section 2: Poison Pill Handling")
print("="*60)

# Create a directory with JSON files — some valid, some malformed
json_source_dir = "/tmp/ch9_poison_pill_source"
if os.path.exists(json_source_dir):
    shutil.rmtree(json_source_dir)
os.makedirs(json_source_dir)

# Write valid JSON records
valid_records = [
    '{"user_id": "u001", "event": "click", "amount": 10.5}',
    '{"user_id": "u002", "event": "purchase", "amount": 99.0}',
    '{"user_id": "u003", "event": "click", "amount": 5.25}',
]

# Write a malformed "poison pill" record
poison_records = [
    '{"user_id": "u004", "event": INVALID_JSON',   # broken JSON
    '{"user_id": null, "event": "click", "amount": "not_a_number"}',
]

all_records = valid_records + poison_records
with open(os.path.join(json_source_dir, "batch_001.json"), "w") as f:
    f.write("\n".join(all_records))

# ── FIX: PERMISSIVE mode with corrupt record column ──
event_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("_corrupt_record", StringType(), True),  # captures bad rows
])

checkpoint_dir_2 = "/tmp/ch9_poison_pill_checkpoint"
if os.path.exists(checkpoint_dir_2):
    shutil.rmtree(checkpoint_dir_2)

json_stream = spark.readStream \
    .format("json") \
    .schema(event_schema) \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .load(json_source_dir)

# Separate good records from quarantined bad records
good_records = json_stream.filter(col("_corrupt_record").isNull()) \
    .drop("_corrupt_record")

quarantined = json_stream.filter(col("_corrupt_record").isNotNull()) \
    .select("_corrupt_record")

# Write good records to one sink
query_good = good_records.writeStream \
    .queryName("ch9_good_records") \
    .format("memory") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir_2 + "_good") \
    .trigger(availableNow=True) \
    .start()

# Write quarantined records to another sink
query_quarantine = quarantined.writeStream \
    .queryName("ch9_quarantined") \
    .format("memory") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir_2 + "_quarantine") \
    .trigger(availableNow=True) \
    .start()

query_good.awaitTermination()
query_quarantine.awaitTermination()

print("\n[RESULT] Good records (stream continued despite poison pills):")
spark.sql("SELECT * FROM ch9_good_records").show(truncate=False)

print("[RESULT] Quarantined (corrupt) records:")
spark.sql("SELECT * FROM ch9_quarantined").show(truncate=False)

# ============================================================================
# Section 3: Preventing Driver OOM
# ============================================================================
# PROBLEM: Using collect(), show(), toPandas() in production streaming
#          code causes driver heap exhaustion over time.
# FIX:     Use StreamingQueryListener for metrics instead of pulling
#          data to the driver.
# ============================================================================

print("="*60)
print("Section 3: Driver OOM Prevention Patterns")
print("="*60)

print("""
╔══════════════════════════════════════════════════════════════╗
║  ANTI-PATTERN: Driver OOM in streaming                      ║
╠══════════════════════════════════════════════════════════════╣
║                                                              ║
║  # ✗ BAD — do NOT do this in production streams:            ║
║  df.writeStream.foreachBatch(lambda batch_df, id:           ║
║      batch_df.collect()  # pulls all data to driver!        ║
║  )                                                           ║
║                                                              ║
║  # ✗ BAD — show() on every micro-batch fragments heap:      ║
║  df.writeStream.foreachBatch(lambda batch_df, id:           ║
║      batch_df.show()     # seems harmless, causes OOM       ║
║  )                                                           ║
║                                                              ║
╠══════════════════════════════════════════════════════════════╣
║  CORRECT PATTERN:                                            ║
║                                                              ║
║  # ✓ GOOD — use StreamingQueryListener for metrics:         ║
║  class MyListener(StreamingQueryListener):                   ║
║      def onQueryProgress(self, event):                       ║
║          metrics = event.progress  # lightweight, no collect ║
║          send_to_datadog(metrics)                            ║
║                                                              ║
║  # ✓ GOOD — use observe() for data quality:                 ║
║  df.observe("quality", count(lit(1)).alias("row_count"))    ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================================================
# Section 4: Zombie Stream Detection
# ============================================================================
# PROBLEM: A query appears "Running" in the UI but is not processing
#          any new data.
# FIX:     Check query.status and query.recentProgress to verify
#          that progress is actually advancing.
# ============================================================================

print("="*60)
print("Section 4: Zombie Stream Detection")
print("="*60)

checkpoint_dir_4 = "/tmp/ch9_zombie_check"
if os.path.exists(checkpoint_dir_4):
    shutil.rmtree(checkpoint_dir_4)

zombie_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 50) \
    .option("numPartitions", 2) \
    .load()

query_zombie = zombie_stream.writeStream \
    .queryName("ch9_zombie_check") \
    .format("memory") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir_4) \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(12)


def check_for_zombie(query, stale_threshold_batches=5):
    """
    Detect zombie streams by checking if progress is advancing.
    In production, you would run this check periodically from
    a separate monitoring thread or notebook.
    """
    recent = query.recentProgress
    status = query.status

    print(f"\n[ZOMBIE-CHECK] Query: {query.name}")
    print(f"  Status message   : {status['message']}")
    print(f"  isDataAvailable  : {status['isDataAvailable']}")
    print(f"  isTriggerActive  : {status['isTriggerActive']}")
    print(f"  Recent progress entries: {len(recent)}")

    if not recent:
        print("  ⚠ No progress entries — query may be stuck at initialization")
        return

    # Check if batch IDs are advancing
    batch_ids = [p["batchId"] for p in recent]
    print(f"  Recent batch IDs : {batch_ids}")

    if len(set(batch_ids)) == 1 and len(batch_ids) >= stale_threshold_batches:
        print("  ‼ ZOMBIE DETECTED: Same batch ID across all recent progress!")
        print("  → Remediation steps:")
        print("    1. Collect a thread dump from the Executors tab")
        print("    2. Check for thread deadlocks (actions inside UDFs)")
        print("    3. For file sources, check for metadata bottlenecks")
        print("    4. Prune or archive old source files")
    else:
        print("  ✓ Query is progressing normally.")


check_for_zombie(query_zombie)

query_zombie.stop()

# ============================================================================
# Cleanup
# ============================================================================
spark.streams.removeListener(lag_listener)
print("\n[INFO] All debugging demonstrations complete.")

spark.stop()
