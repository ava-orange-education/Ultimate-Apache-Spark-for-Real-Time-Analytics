# ============================================================================
# Setting SLAs and Building Monitoring Dashboards
# ============================================================================
# This example demonstrates how to:
#
#   1. Define SLAs upfront — latency, throughput, and uptime targets
#   2. Choose processing mode based on SLA requirements
#   3. Build a StreamingQueryListener that logs SLA metrics to a
#      Delta table for historical dashboard queries
#   4. Implement proactive alerting when SLA thresholds are breached
#
# In production, the Delta table written by the listener powers a
# Databricks SQL dashboard with real-time health metrics, historical
# trends, and cost analysis.
#
# PREREQUISITES:
#   - PySpark 3.4+ / Databricks Runtime 13.3 LTS or later
#   - Delta Lake (included in Databricks; for OSS add delta-spark)
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col, window, count, avg, max as _max, min as _min,
    current_timestamp, lit, expr, sum as _sum, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, IntegerType, LongType
)
from datetime import datetime
import json
import os
import shutil
import time

# ============================================================================
# Spark Session
# ============================================================================
spark = SparkSession.builder \
    .appName("Ch9_SLA_Monitoring") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Section 1: Defining SLAs and Processing Mode Selection
# ============================================================================

print("="*60)
print("Section 1: SLA Definitions and Processing Mode Selection")
print("="*60)

print("""
╔══════════════════════════════════════════════════════════════╗
║  SLA REQUIREMENT → PROCESSING MODE SELECTION                 ║
╠══════════════════════════════════════════════════════════════╣
║                                                              ║
║  Latency SLA          Recommended Mode                      ║
║  ───────────          ────────────────                      ║
║  Sub-second           Real-Time Mode (.trigger(realTime=))  ║
║    freshness          • Always-on source connection          ║
║                       • Update output mode only              ║
║                       • Limited operator support             ║
║                                                              ║
║  Multi-second         Micro-Batch (.trigger(processingTime))║
║    freshness          • Full operator support                ║
║                       • Exactly-once semantics               ║
║                       • Minimize shuffles for lower latency  ║
║                                                              ║
║  Hours / daily        Batch-style (.trigger(availableNow))  ║
║    freshness          • Processes all available data, stops  ║
║                       • Cluster shuts down → cost savings    ║
║                       • Incremental processing benefits      ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝

Core SLA Pillars:
  1. Latency (Data Freshness): event-to-sink delay
  2. Throughput: minimum events/sec without backlog growth
  3. Uptime / Recovery: % time the stream is active
""")

# ── Define our example SLA thresholds ──
SLA_CONFIG = {
    "max_batch_duration_ms": 5000,      # batch must complete within 5s
    "min_throughput_rows_per_sec": 50,   # must process at least 50 rows/sec
    "max_backlog_ratio": 1.5,           # input/processing ratio threshold
    "max_consecutive_breaches": 3,      # alert after N consecutive breaches
}

print(f"\n[SLA CONFIG] Active thresholds:")
for k, v in SLA_CONFIG.items():
    print(f"  {k}: {v}")

# ============================================================================
# Section 2: SLA Monitoring Listener with Delta Logging
# ============================================================================
# This listener:
#   1. Evaluates SLA compliance on every batch
#   2. Accumulates metrics rows for batch writing to Delta
#   3. Triggers alerts when thresholds are breached
# ============================================================================

print("\n" + "="*60)
print("Section 2: SLA Monitoring Listener")
print("="*60)


class SLAMonitoringListener(StreamingQueryListener):
    """
    Production SLA monitoring listener that evaluates compliance
    on every batch and collects metrics for dashboard storage.
    """

    def __init__(self, sla_config):
        self.sla = sla_config
        self.consecutive_breaches = 0
        self.metrics_buffer = []
        self.total_batches = 0
        self.compliant_batches = 0

    def onQueryStarted(self, event):
        self.consecutive_breaches = 0
        self.metrics_buffer = []
        self.total_batches = 0
        self.compliant_batches = 0
        print(f"[SLA] Monitoring started for: {event.name}")

    def onQueryProgress(self, event):
        progress = event.progress
        durations = progress.durationMs or {}
        self.total_batches += 1

        # ── Extract metrics ──
        batch_id = progress.batchId
        input_rate = progress.inputRowsPerSecond
        process_rate = progress.processedRowsPerSecond
        num_rows = progress.numInputRows
        trigger_ms = durations.get("triggerExecution", 0)
        add_batch_ms = durations.get("addBatch", 0)
        timestamp = datetime.now().isoformat()

        # ── Evaluate SLA compliance ──
        breaches = []

        # Check batch duration SLA
        if trigger_ms > self.sla["max_batch_duration_ms"]:
            breaches.append(
                f"Batch duration {trigger_ms}ms > "
                f"{self.sla['max_batch_duration_ms']}ms limit"
            )

        # Check throughput SLA
        if (process_rate > 0 and
                process_rate < self.sla["min_throughput_rows_per_sec"]):
            breaches.append(
                f"Throughput {process_rate:.0f} rows/s < "
                f"{self.sla['min_throughput_rows_per_sec']} rows/s minimum"
            )

        # Check backlog ratio SLA
        if input_rate > 0 and process_rate > 0:
            ratio = input_rate / process_rate
            if ratio > self.sla["max_backlog_ratio"]:
                breaches.append(
                    f"Backlog ratio {ratio:.2f} > "
                    f"{self.sla['max_backlog_ratio']} limit"
                )

        is_compliant = len(breaches) == 0
        if is_compliant:
            self.compliant_batches += 1
            self.consecutive_breaches = 0
        else:
            self.consecutive_breaches += 1

        # ── Build metrics row for Delta ──
        metric_row = {
            "timestamp": timestamp,
            "batch_id": batch_id,
            "input_rows_per_sec": input_rate,
            "processed_rows_per_sec": process_rate,
            "num_input_rows": num_rows,
            "trigger_execution_ms": trigger_ms,
            "add_batch_ms": add_batch_ms,
            "is_compliant": is_compliant,
            "breach_details": "; ".join(breaches) if breaches else None,
        }
        self.metrics_buffer.append(metric_row)

        # ── Print status ──
        status = "✓ COMPLIANT" if is_compliant else "✗ BREACHED"
        print(f"[SLA] Batch {batch_id}: {status}")
        for b in breaches:
            print(f"       → {b}")

        # ── Proactive alerting ──
        if self.consecutive_breaches >= self.sla["max_consecutive_breaches"]:
            self._send_alert(batch_id, breaches)

    def onQueryTerminated(self, event):
        self._print_summary()
        if event.exception:
            print(f"\n[SLA] ‼ Query terminated with EXCEPTION:")
            print(f"  {event.exception}")
            # In production: send critical alert

    def _send_alert(self, batch_id, breaches):
        """
        In production, this would call:
          - Slack webhook
          - PagerDuty API
          - Databricks SQL Alert (via webhook)
        """
        print(f"\n  🚨 SLA ALERT: {self.consecutive_breaches} consecutive "
              f"breaches detected at batch {batch_id}!")
        print(f"  Latest breaches: {breaches}")
        print(f"  → In production: notify on-call via PagerDuty/Slack\n")

    def _print_summary(self):
        """Print SLA compliance summary on query termination."""
        if self.total_batches == 0:
            return

        compliance_pct = (self.compliant_batches / self.total_batches) * 100

        print(f"\n{'='*60}")
        print(f"SLA COMPLIANCE REPORT")
        print(f"{'='*60}")
        print(f"  Total batches     : {self.total_batches}")
        print(f"  Compliant batches : {self.compliant_batches}")
        print(f"  Compliance rate   : {compliance_pct:.1f}%")
        print(f"  Max consecutive   : (tracked during run)")
        print(f"  Metrics collected : {len(self.metrics_buffer)} rows")

    def get_metrics_buffer(self):
        """Return collected metrics for writing to Delta."""
        return self.metrics_buffer


sla_listener = SLAMonitoringListener(SLA_CONFIG)
spark.streams.addListener(sla_listener)

# ============================================================================
# Section 3: Run a Streaming Query Under SLA Monitoring
# ============================================================================

print("\n" + "="*60)
print("Section 3: Running Stream with SLA Monitoring")
print("="*60)

rate_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 300) \
    .option("numPartitions", 2) \
    .load()

events = rate_stream.select(
    col("timestamp").alias("event_time"),
    (col("value") % 10).alias("region_id"),
    (col("value") * 2.5).cast("double").alias("order_value")
)

# Simple aggregation to generate meaningful metrics
agg = events \
    .withWatermark("event_time", "10 seconds") \
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("region_id")
    ) \
    .agg(
        count("*").alias("order_count"),
        _sum("order_value").alias("total_value")
    )

checkpoint_dir = "/tmp/ch9_sla_monitoring"
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

query = agg.writeStream \
    .queryName("ch9_sla_monitored_stream") \
    .format("memory") \
    .outputMode("update") \
    .option("checkpointLocation", checkpoint_dir) \
    .trigger(processingTime="5 seconds") \
    .start()

print("[INFO] Running SLA-monitored stream for 30 seconds...")
time.sleep(30)

query.stop()

# ============================================================================
# Section 4: Write Metrics to Delta for Dashboard Queries
# ============================================================================

print("\n" + "="*60)
print("Section 4: Metrics Storage for Dashboard")
print("="*60)

metrics_data = sla_listener.get_metrics_buffer()

if metrics_data:
    metrics_schema = StructType([
        StructField("timestamp", StringType(), False),
        StructField("batch_id", LongType(), False),
        StructField("input_rows_per_sec", DoubleType(), True),
        StructField("processed_rows_per_sec", DoubleType(), True),
        StructField("num_input_rows", LongType(), True),
        StructField("trigger_execution_ms", LongType(), True),
        StructField("add_batch_ms", LongType(), True),
        StructField("is_compliant", StringType(), True),
        StructField("breach_details", StringType(), True),
    ])

    # Convert boolean to string for wider compatibility
    for m in metrics_data:
        m["is_compliant"] = str(m["is_compliant"])

    metrics_df = spark.createDataFrame(metrics_data, schema=metrics_schema)

    print("\n[METRICS] Collected SLA metrics (sample):")
    metrics_df.show(10, truncate=False)

    # ── In production, write to Delta: ──
    # metrics_df.write \
    #     .format("delta") \
    #     .mode("append") \
    #     .saveAsTable("monitoring.streaming_sla_metrics")

    # ── Dashboard query examples ──
    print("\n[DASHBOARD] Example queries for Databricks SQL dashboard:")
    print("""
  -- Real-Time Health: Backlog Trend (last 1 hour)
  SELECT timestamp, input_rows_per_sec, processed_rows_per_sec
  FROM monitoring.streaming_sla_metrics
  WHERE timestamp > current_timestamp() - INTERVAL 1 HOUR
  ORDER BY timestamp;

  -- SLA Compliance Rate (daily)
  SELECT DATE(timestamp) as day,
         COUNT(*) as total_batches,
         SUM(CASE WHEN is_compliant = 'True' THEN 1 ELSE 0 END) as compliant,
         ROUND(SUM(CASE WHEN is_compliant = 'True' THEN 1 ELSE 0 END)
               * 100.0 / COUNT(*), 2) as compliance_pct
  FROM monitoring.streaming_sla_metrics
  GROUP BY DATE(timestamp)
  ORDER BY day DESC;

  -- Breach Analysis
  SELECT timestamp, batch_id, breach_details
  FROM monitoring.streaming_sla_metrics
  WHERE is_compliant = 'False'
  ORDER BY timestamp DESC
  LIMIT 50;

  -- Average Batch Duration Trend (for right-sizing)
  SELECT DATE_TRUNC('hour', timestamp) as hour,
         AVG(trigger_execution_ms) as avg_trigger_ms,
         AVG(add_batch_ms) as avg_add_batch_ms,
         AVG(processed_rows_per_sec) as avg_throughput
  FROM monitoring.streaming_sla_metrics
  GROUP BY DATE_TRUNC('hour', timestamp)
  ORDER BY hour DESC;
""")

    # ── Databricks SQL Alert example ──
    print("[ALERTING] Databricks SQL Alert configuration:")
    print("""
  -- Alert query: fires when unprocessed rows exceed threshold for 10+ min
  SELECT COUNT(*) as breach_count
  FROM monitoring.streaming_sla_metrics
  WHERE is_compliant = 'False'
    AND timestamp > current_timestamp() - INTERVAL 10 MINUTES;

  -- Alert condition: breach_count > 0
  -- Notification: Slack channel #streaming-alerts or PagerDuty
  -- Rearm interval: 5 minutes
""")

else:
    print("[METRICS] No metrics collected.")

# ============================================================================
# Cleanup
# ============================================================================
spark.streams.removeListener(sla_listener)
print("\n[INFO] SLA monitoring demonstrations complete.")

spark.stop()
