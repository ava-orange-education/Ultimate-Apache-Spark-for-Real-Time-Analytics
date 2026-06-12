# ============================================================================
# Optimizing Stateful Operations and Shuffle Performance
# ============================================================================
# This example demonstrates the key levers for optimizing stateful
# streaming pipelines:
#
#   1. RocksDB State Store — off-heap state management for large state
#   2. Shuffle Partition Tuning — sizing partitions for streaming workloads
#   3. Watermark Management — controlling state growth and expiration
#   4. State Metrics Monitoring — detecting unbounded state growth
#   5. Checkpoint I/O Best Practices — versioned, isolated checkpoints
#
# PREREQUISITES:
#   - PySpark 3.4+ / Databricks Runtime 13.3 LTS or later
#   - For RocksDB: local SSD on executor nodes (Databricks provides this)
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col, window, count, avg, max as _max, min as _min,
    current_timestamp, expr, lit, sum as _sum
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
# Spark Session with Stateful Tuning Configurations
# ============================================================================
spark = SparkSession.builder \
    .appName("Ch9_StatefulOptimization") \
    .config("spark.sql.shuffle.partitions", "10") \
    .config("spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state."
            "RocksDBStateStoreProvider") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Section 1: RocksDB State Store Configuration
# ============================================================================
# The default in-memory state store keeps all state on the JVM heap,
# leading to GC pressure and OOM errors for high-cardinality keys.
#
# RocksDB stores state off-heap and spills to local disk, enabling:
#   - Reduced GC pauses
#   - State sizes larger than executor heap memory
#   - More predictable latency under load
#
# When to use RocksDB:
#   - High-cardinality groupBy keys (user IDs, session IDs, device IDs)
#   - Large watermark thresholds (hours or days)
#   - Sliding windows with high overlap
# ============================================================================

print("="*60)
print("Section 1: RocksDB State Store Configuration")
print("="*60)

# Show the active state store provider
provider = spark.conf.get(
    "spark.sql.streaming.stateStore.providerClass",
    "default (HDFSBackedStateStore)"
)
print(f"\n[CONFIG] Active state store provider:")
print(f"  {provider}")

# Additional RocksDB tuning options (for reference)
print("""
[REFERENCE] Key RocksDB configuration options:

  # Enable RocksDB as the state store provider
  spark.sql.streaming.stateStore.providerClass=
    org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider

  # Enable changelog checkpointing (Databricks) — reduces checkpoint I/O
  # by writing only changed keys instead of full snapshots
  spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true

  # Tune RocksDB block cache (default 256MB per state store instance)
  spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB=512
""")

# ============================================================================
# Section 2: Shuffle Partition Tuning for Streaming
# ============================================================================
# Spark's default is 200 shuffle partitions — almost always wrong for
# streaming:
#   - Too many partitions for low volume → scheduling overhead
#   - Too few partitions for high volume → large tasks, spills, skew
#
# Rule of Thumb: Target 50 MB – 200 MB per partition per micro-batch.
#
# Example: 1 GB per batch ÷ 100 MB target = 10 partitions
#
# IMPORTANT: Align partition count to your cluster's total task slots
# (executors × cores) to avoid idle cores or unnecessary queuing.
# ============================================================================

print("="*60)
print("Section 2: Shuffle Partition Tuning")
print("="*60)

current_partitions = spark.conf.get("spark.sql.shuffle.partitions")
print(f"\n[CONFIG] spark.sql.shuffle.partitions = {current_partitions}")

print("""
[GUIDE] Sizing shuffle partitions for streaming:

  Data per batch    Recommended partitions    Rationale
  ─────────────     ──────────────────────    ─────────────────────
  < 50 MB           2–4                       Minimize scheduling overhead
  50 MB – 500 MB    4–10                      Balance parallelism
  500 MB – 2 GB     10–20                     Keep tasks ~100 MB
  2 GB – 10 GB      20–50                     Avoid large tasks & spills
  > 10 GB           50–100+                   Match to cluster task slots

  Always verify: total_task_slots = num_executors × cores_per_executor
  Ideal: partitions ≈ total_task_slots (or a small multiple)
""")

# ============================================================================
# Section 3: Watermark Management — Controlling State Growth
# ============================================================================
# Without watermarks, stateful operations retain ALL keys indefinitely,
# leading to unbounded state growth.
#
# Watermarks tell Spark when to drop old state:
#   - Short watermark (1 hour):  small state, drops late data quickly
#   - Long watermark  (7 days):  handles very late data, large state
# ============================================================================

print("="*60)
print("Section 3: Watermark Management and Windowed Aggregation")
print("="*60)

# ── State Monitoring Listener ──
class StateMonitorListener(StreamingQueryListener):
    """Monitors state operator metrics to detect unbounded growth."""

    def __init__(self):
        self.state_history = []

    def onQueryStarted(self, event):
        self.state_history = []

    def onQueryProgress(self, event):
        progress = event.progress
        state_ops = progress.stateOperators or []
        batch_id = progress.batchId

        for i, op in enumerate(state_ops):
            entry = {
                "batch_id": batch_id,
                "operator": i,
                "numRowsTotal": op.numRowsTotal,
                "numRowsUpdated": op.numRowsUpdated,
                "numRowsRemoved": op.numRowsRemoved,
                "memoryUsedBytes": op.memoryUsedBytes,
            }
            self.state_history.append(entry)
            print(f"[STATE] Batch {batch_id}, Op[{i}]: "
                  f"total={op.numRowsTotal}, "
                  f"updated={op.numRowsUpdated}, "
                  f"removed={op.numRowsRemoved}, "
                  f"memory={op.memoryUsedBytes} bytes")

    def onQueryTerminated(self, event):
        # Analyze state growth trend
        if len(self.state_history) >= 3:
            totals = [e["numRowsTotal"] for e in self.state_history]
            if all(totals[i] < totals[i+1] for i in range(len(totals)-1)):
                print("\n  ⚠ WARNING: State is growing monotonically!")
                print("  → Check watermark threshold or event-time distribution")
            else:
                print("\n  ✓ State size appears stable (watermark is effective)")


state_listener = StateMonitorListener()
spark.streams.addListener(state_listener)

# Generate streaming data
rate_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 200) \
    .option("numPartitions", 2) \
    .load()

events = rate_stream.select(
    col("timestamp").alias("event_time"),
    (col("value") % 20).alias("device_id"),
    (col("value") * 0.75).cast("double").alias("temperature")
)

# ── Apply watermark and windowed aggregation ──
# The 10-second watermark tells Spark to drop state for windows
# older than 10 seconds past the maximum observed event time.
windowed_agg = events \
    .withWatermark("event_time", "10 seconds") \
    .groupBy(
        window(col("event_time"), "10 seconds", "5 seconds"),
        col("device_id")
    ) \
    .agg(
        count("*").alias("event_count"),
        avg("temperature").alias("avg_temp"),
        _max("temperature").alias("max_temp")
    )

checkpoint_dir_3 = "/tmp/ch9_stateful_optimization"
if os.path.exists(checkpoint_dir_3):
    shutil.rmtree(checkpoint_dir_3)

query_stateful = windowed_agg.writeStream \
    .queryName("ch9_stateful_demo") \
    .format("memory") \
    .outputMode("update") \
    .option("checkpointLocation", checkpoint_dir_3) \
    .trigger(processingTime="5 seconds") \
    .start()

print("\n[INFO] Running stateful query with watermark...")
time.sleep(25)

# Show aggregated results
print("\n[RESULT] Windowed aggregation output:")
spark.sql("""
    SELECT window.start, window.end, device_id, event_count,
           round(avg_temp, 2) as avg_temp, round(max_temp, 2) as max_temp
    FROM ch9_stateful_demo
    ORDER BY window.start DESC, device_id
    LIMIT 20
""").show(truncate=False)

query_stateful.stop()

# ============================================================================
# Section 4: Checkpoint I/O Best Practices
# ============================================================================
# Each micro-batch must commit state and progress to the checkpoint
# before it is considered complete.
#
# Best Practices:
#   - Use high-throughput storage (S3 Standard, ADLS Gen2)
#   - Each query MUST have its own unique checkpoint directory
#   - Version checkpoint paths when query logic changes:
#       .../checkpoints/v1/  →  .../checkpoints/v2/
#   - NEVER reuse checkpoints after breaking changes (schema, stateful
#     logic, aggregation restructuring)
# ============================================================================

print("\n" + "="*60)
print("Section 4: Checkpoint I/O Best Practices")
print("="*60)

print("""
[BEST PRACTICE] Checkpoint directory management:

  # Each query gets its own isolated checkpoint
  query_a.option("checkpointLocation", "/mnt/checkpoints/pipeline_a/v1/")
  query_b.option("checkpointLocation", "/mnt/checkpoints/pipeline_b/v1/")

  # When you make a BREAKING change to query logic:
  #   - Changed stateful logic (new groupBy keys, different aggregation)
  #   - Altered schema (added/removed columns)
  #   - Restructured windowing
  # → Bump the version and start fresh:
  query_a.option("checkpointLocation", "/mnt/checkpoints/pipeline_a/v2/")

  # The v1 checkpoint is immutable — keep it until v2 is confirmed stable.

  ⚠ Reusing a checkpoint after breaking changes causes:
    - Recovery failure (AnalysisException on restart)
    - Silent data corruption (wrong aggregation results)
""")

# ============================================================================
# Cleanup
# ============================================================================
spark.streams.removeListener(state_listener)
print("\n[INFO] Stateful optimization demonstrations complete.")

spark.stop()
