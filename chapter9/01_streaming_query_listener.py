# ============================================================================
# Monitoring Tools: StreamingQueryListener, Metrics APIs, and Observe API
# ============================================================================
# This example demonstrates the three layers of streaming observability:
#
#   1. Interactive Metrics — query.status and query.lastProgress for ad-hoc
#      checks in notebooks.
#   2. StreamingQueryListener — push-based, production-grade monitoring that
#      decouples observability from business logic.
#   3. DataFrame.observe() API — inject custom business-level metrics
#      (e.g., null counts, value distributions) into the listener flow.
#
# Together, these tools answer two separate questions:
#   - Infrastructure: "Is Spark running and keeping up?"
#   - Data Quality:   "Is the data valid and correct?"
#
# PREREQUISITES:
#   - PySpark 3.4+ / Databricks Runtime 13.3 LTS or later
#   - A cluster with at least 2 cores
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col, count, sum as _sum, lit, current_timestamp,
    expr, window, when, isnull
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
)
import json
import os
import shutil
import time

# ============================================================================
# Spark Session
# ============================================================================
spark = SparkSession.builder \
    .appName("Ch9_MonitoringTools") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Section 1: Custom StreamingQueryListener
# ============================================================================
# The StreamingQueryListener is the standard mechanism for asynchronous
# monitoring. It listens for three lifecycle events:
#   - onQueryStarted:    when a query begins
#   - onQueryProgress:   when a batch completes (push metrics here)
#   - onQueryTerminated: when a query stops (send alerts here)
# ============================================================================

class ProductionStreamingListener(StreamingQueryListener):
    """
    A production-grade StreamingQueryListener that captures key metrics
    from every micro-batch and logs them. In a real deployment, you would
    replace the print statements with calls to your observability platform
    (e.g., Datadog, Prometheus push gateway, CloudWatch).
    """

    def onQueryStarted(self, event):
        """Triggered when a streaming query starts."""
        print(f"\n{'='*60}")
        print(f"[LISTENER] Query STARTED")
        print(f"  Query ID : {event.id}")
        print(f"  Run ID   : {event.runId}")
        print(f"  Name     : {event.name}")
        print(f"{'='*60}\n")

    def onQueryProgress(self, event):
        """
        Triggered after every completed micro-batch.
        This is where you push metrics to your dashboarding tool.
        """
        progress = event.progress

        # ── Core throughput metrics ──
        input_rows_per_sec = progress.inputRowsPerSecond
        processed_rows_per_sec = progress.processedRowsPerSecond
        num_input_rows = progress.numInputRows
        batch_id = progress.batchId

        # ── Batch duration breakdown ──
        durations = progress.durationMs or {}

        # ── State operator metrics (for stateful queries) ──
        state_ops = progress.stateOperators or []

        print(f"\n[LISTENER] Query Progress — Batch {batch_id}")
        print(f"  Input Rows/sec     : {input_rows_per_sec:.2f}")
        print(f"  Processed Rows/sec : {processed_rows_per_sec:.2f}")
        print(f"  Total Input Rows   : {num_input_rows}")
        print(f"  Durations (ms)     : {json.dumps(durations, indent=4)}")

        if state_ops:
            for i, op in enumerate(state_ops):
                print(f"  State Operator [{i}]:")
                print(f"    numRowsTotal   : {op.numRowsTotal}")
                print(f"    numRowsUpdated : {op.numRowsUpdated}")
                print(f"    memoryUsedBytes: {op.memoryUsedBytes}")

        # ── Observed Metrics (from DataFrame.observe()) ──
        observed = progress.observedMetrics or {}
        if observed:
            print(f"  Observed Metrics   : {json.dumps(observed, indent=4)}")

        # ── Lag detection: alert if processing cannot keep up ──
        if input_rows_per_sec > 0 and processed_rows_per_sec > 0:
            ratio = processed_rows_per_sec / input_rows_per_sec
            if ratio < 0.8:
                print(f"  ⚠ WARNING: Processing rate ({processed_rows_per_sec:.0f} "
                      f"rows/s) is below 80% of input rate "
                      f"({input_rows_per_sec:.0f} rows/s). "
                      f"Pipeline may be lagging!")

    def onQueryTerminated(self, event):
        """
        Triggered when a query stops — either by user command or exception.
        This is the critical place to send PagerDuty / Slack alerts.
        """
        print(f"\n{'='*60}")
        print(f"[LISTENER] Query TERMINATED")
        print(f"  Query ID  : {event.id}")
        print(f"  Run ID    : {event.runId}")
        if event.exception:
            print(f"  ‼ EXCEPTION: {event.exception}")
            # In production: send alert to PagerDuty / Slack / email
        else:
            print(f"  Stopped gracefully (no exception)")
        print(f"{'='*60}\n")


# Register the listener with the Spark session
listener = ProductionStreamingListener()
spark.streams.addListener(listener)
print("[INFO] StreamingQueryListener registered.")

# ============================================================================
# Section 2: Generate a synthetic streaming source
# ============================================================================
# We use rate-micro-batch source for deterministic, controllable streaming
# data generation.
# ============================================================================

rate_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 100) \
    .option("numPartitions", 2) \
    .load()

# Simulate a realistic event stream with nullable fields
events = rate_stream.select(
    col("timestamp").alias("event_time"),
    (col("value") % 5).alias("region_id"),
    # Introduce ~10% null user_ids to demonstrate observe() quality checks
    when(col("value") % 10 == 0, lit(None))
        .otherwise(col("value").cast("string"))
        .alias("user_id"),
    (col("value") * 1.5).cast("double").alias("amount")
)

# ============================================================================
# Section 3: DataFrame.observe() — Business-Level Data Quality Metrics
# ============================================================================
# The Observe API injects custom aggregate metrics into the
# StreamingQueryListener flow. These appear in progress.observedMetrics.
#
# This bridges infrastructure monitoring ("Is Spark running?")
# with data quality monitoring ("Is the data valid?").
# ============================================================================

observed_events = events.observe(
    "data_quality_metrics",
    count(lit(1)).alias("total_rows"),
    _sum(when(isnull(col("user_id")), 1).otherwise(0)).alias("null_user_ids"),
    _sum(when(col("amount") < 0, 1).otherwise(0)).alias("negative_amounts")
)

# ============================================================================
# Section 4: Write stream with a memory sink and inspect metrics
# ============================================================================

# Clean up any previous checkpoint
checkpoint_dir = "/tmp/ch9_monitoring_checkpoint"
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

query = observed_events.writeStream \
    .queryName("ch9_monitoring_demo") \
    .format("memory") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir) \
    .trigger(processingTime="5 seconds") \
    .start()

# ============================================================================
# Section 5: Interactive Metrics — status and lastProgress
# ============================================================================
# These are useful for ad-hoc checks in notebooks.
# ============================================================================

print("\n[INFO] Waiting for a few batches to complete...")
time.sleep(15)

# ── query.status ──
status = query.status
print(f"\n{'='*60}")
print("[INTERACTIVE] query.status:")
print(f"  message          : {status['message']}")
print(f"  isDataAvailable  : {status['isDataAvailable']}")
print(f"  isTriggerActive  : {status['isTriggerActive']}")

# ── query.lastProgress ──
last_progress = query.lastProgress
if last_progress:
    print(f"\n[INTERACTIVE] query.lastProgress (summary):")
    print(f"  id                   : {last_progress['id']}")
    print(f"  runId                : {last_progress['runId']}")
    print(f"  batchId              : {last_progress['batchId']}")
    print(f"  numInputRows         : {last_progress['numInputRows']}")
    print(f"  inputRowsPerSecond   : {last_progress['inputRowsPerSecond']}")
    print(f"  processedRowsPerSecond: {last_progress['processedRowsPerSecond']}")

    # State operators (empty for stateless queries)
    state_ops = last_progress.get("stateOperators", [])
    if state_ops:
        for op in state_ops:
            print(f"  stateOperators.numRowsTotal  : {op['numRowsTotal']}")
            print(f"  stateOperators.memoryUsedBytes: {op['memoryUsedBytes']}")
else:
    print("[INTERACTIVE] No progress available yet.")

# ── query.recentProgress ──
recent = query.recentProgress
print(f"\n[INTERACTIVE] Number of recent progress entries: {len(recent)}")

# ============================================================================
# Section 6: Query the in-memory sink to verify data
# ============================================================================

result_df = spark.sql("SELECT * FROM ch9_monitoring_demo LIMIT 10")
print("\n[DATA] Sample rows from the monitored stream:")
result_df.show(truncate=False)

# ============================================================================
# Cleanup
# ============================================================================
print("\n[INFO] Stopping the streaming query...")
query.stop()

# Remove the listener
spark.streams.removeListener(listener)
print("[INFO] StreamingQueryListener removed. Done.")

spark.stop()
