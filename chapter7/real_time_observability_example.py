# ============================================================================
# Real-Time Mode: Observability and Latency Measurement
# ============================================================================
# This example demonstrates two complementary approaches for monitoring
# streaming pipelines, especially relevant for Real-Time Mode (RTM):
#
# 1. StreamingQueryListener — monitors system-level metrics like
#    processing latency, source queuing latency, and end-to-end latency
#    from Spark's StreamingQueryProgress.
#
# 2. DataFrame.observe() API — measures business-level latency by
#    comparing the event_time in each record against the current wall
#    clock, giving the true end-to-end delay as seen by the application.
#
# In Real-Time Mode, StreamingQueryProgress includes an additional
# "rtmMetrics" block with percentile breakdowns (P0, P50, P99) for:
#   - processingLatencyMs: time to process each record
#   - sourceQueuingLatencyMs: time the record waited in the source buffer
#   - e2eLatencyMs: total system-level end-to-end latency
#
# PREREQUISITES FOR REAL-TIME MODE:
#   - Databricks Runtime 16.4 LTS or later
#   - Dedicated cluster with Spark config:
#       spark.databricks.streaming.realTimeMode.enabled true
#   - Photon disabled, autoscaling disabled, no spot instances
#   - Output mode must be "update" (only mode supported in RTM)
#   - Use .trigger(realTime="5 minutes") to enable RTM
#
# NOTE: This example runs in standard micro-batch mode for portability.
# To enable Real-Time Mode, switch to .trigger(realTime="5 minutes")
# with outputMode("update") and a Kafka/streaming sink.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import col, avg, unix_timestamp, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import os, shutil, json

spark = SparkSession.builder.appName("RealTimeObservabilityExample").getOrCreate()

# ============================================================================
# 1. StreamingQueryListener: System-Level Monitoring
# ============================================================================
# This listener fires on every micro-batch (or continuously in RTM).
# It inspects the progress metrics and alerts if latency exceeds a threshold.

class RealTimeMonitor(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(f"Query started: {event.id}")

    def onQueryProgress(self, event):
        # In Real-Time Mode, rtmMetrics provides percentile latencies.
        # In standard micro-batch mode, rtmMetrics will be empty/None.
        rtm = event.progress.observedMetrics

        # Standard metrics available in all modes
        batch_id = event.progress.batchId
        num_rows = event.progress.numInputRows
        proc_rate = event.progress.processedRowsPerSecond

        print(f"Batch {batch_id}: {num_rows} rows, "
              f"{proc_rate:.1f} rows/sec")

        # Check observed metrics from .observe() if available
        if rtm:
            for name, metrics in rtm.items():
                print(f"  Observed [{name}]: {metrics}")

    def onQueryTerminated(self, event):
        print(f"Query terminated: {event.id}")

# Register the listener
spark.streams.addListener(RealTimeMonitor())
print("StreamingQueryListener registered.")

# ============================================================================
# 2. DataFrame.observe() API: Business-Level Latency
# ============================================================================
# The .observe() API attaches custom aggregations to the streaming plan
# that are computed alongside normal processing with zero extra cost.
# Results appear in StreamingQueryProgress.observedMetrics.

# Create a streaming source with simulated event times
input_dir = "/tmp/observability_example/events"
checkpoint_dir = "/tmp/observability_example/checkpoints"

for d in (input_dir, checkpoint_dir):
    if os.path.exists(d):
        shutil.rmtree(d)
os.makedirs(input_dir, exist_ok=True)

event_schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("status", StringType(), True),
])

# Sample events with timestamps slightly in the past (simulating real-world delay)
events = [
    {"device_id": "sensor-1", "event_time": "2024-03-15T10:00:00", "status": "active"},
    {"device_id": "sensor-2", "event_time": "2024-03-15T10:00:05", "status": "warning"},
    {"device_id": "sensor-3", "event_time": "2024-03-15T10:00:10", "status": "active"},
    {"device_id": "sensor-1", "event_time": "2024-03-15T10:00:15", "status": "critical"},
    {"device_id": "sensor-4", "event_time": "2024-03-15T10:00:20", "status": "active"},
]

with open(os.path.join(input_dir, "batch1.json"), "w") as f:
    for e in events:
        f.write(json.dumps(e) + "\n")

streaming_df = spark.readStream.schema(event_schema).json(input_dir)

# Attach the .observe() metric: average business latency in seconds.
# This measures the difference between when the event occurred (event_time)
# and when Spark processes it (current_timestamp), giving the true
# end-to-end business delay including ingestion, queuing, and processing.
observed_df = streaming_df.observe(
    "business_latency",
    avg(
        unix_timestamp(current_timestamp()) - unix_timestamp(col("event_time"))
    ).alias("avg_delay_sec")
)

# Write to console — the listener will print observed metrics per batch
query = (observed_df.writeStream
         .outputMode("append")
         .format("console")
         .option("truncate", False)
         .option("checkpointLocation", checkpoint_dir)
         .start()
)

print("Streaming query with .observe() started.")
print("The listener will print business_latency metrics for each batch.")
query.awaitTermination()
