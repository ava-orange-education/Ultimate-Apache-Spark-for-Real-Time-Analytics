# ============================================================================
# Tuning Resource Allocation and Cluster Configuration
# ============================================================================
# This example demonstrates the iterative tuning feedback loop for
# streaming cluster configurations:
#
#   1. Choosing the Right Cluster Type — Job Clusters vs Serverless
#   2. Sizing for Performance and Cost — instance types, workers, Photon
#   3. The Iterative Tuning Feedback Loop — monitor → adjust → verify
#   4. Enhanced Autoscaling (EAS) for Streaming
#   5. RocksDB State Store for Large State Workloads
#
# This script collects real-time metrics and provides guidance on how
# to translate those observations into databricks.yml configuration
# adjustments.
#
# PREREQUISITES:
#   - PySpark 3.4+ / Databricks Runtime 13.3 LTS or later
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col, window, count, avg, sum as _sum, lit,
    current_timestamp, expr
)
import json
import os
import shutil
import time

# ============================================================================
# Spark Session
# ============================================================================
spark = SparkSession.builder \
    .appName("Ch9_ResourceAllocationTuning") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Section 1: Cluster Type Selection Guide
# ============================================================================

print("="*60)
print("Section 1: Choosing the Right Cluster Type")
print("="*60)

print("""
╔══════════════════════════════════════════════════════════════╗
║  Cluster Type Selection for Streaming Workloads             ║
╠══════════════════════════════════════════════════════════════╣
║                                                              ║
║  ✗ All-Purpose Compute                                      ║
║    - Shared resource → "noisy neighbor" risk                ║
║    - Do NOT use for production streaming                    ║
║                                                              ║
║  ✓ Job Clusters (Recommended for steady-state)              ║
║    - Fully isolated environment per task                    ║
║    - Lifecycle managed by Databricks Job Manager            ║
║    - Lower cost than all-purpose                            ║
║    - Best for predictable, consistent data volumes          ║
║                                                              ║
║  ✓ Serverless Compute (for unpredictable volumes)           ║
║    - Databricks manages resource allocation                 ║
║    - Ideal for spiky or unpredictable data patterns         ║
║    - No cluster sizing decisions needed                     ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================================================
# Section 2: Instance Type and Worker Configuration Guide
# ============================================================================

print("="*60)
print("Section 2: Instance Type Selection")
print("="*60)

print("""
╔══════════════════════════════════════════════════════════════╗
║  Instance Type Selection Matrix                              ║
╠══════════════════════════════════════════════════════════════╣
║                                                              ║
║  Workload Type            Recommended Instance Family       ║
║  ─────────────            ───────────────────────────       ║
║  Stateless transforms     Compute-optimized (c5/c6i)       ║
║    (filter, map, enrich)  → CPU-bound, low memory needs    ║
║                                                              ║
║  Stateful operations      Memory-optimized (r5/r6i)        ║
║    (window, join, agg)    → Large state in memory/RocksDB  ║
║                                                              ║
║  RocksDB state store      Storage-optimized (i3/i4i)       ║
║    (millions of keys)     → Local NVMe SSD for state spill ║
║                                                              ║
║  SQL-heavy streaming      Any + Photon enabled             ║
║    (complex aggregations) → Vectorized engine, faster SQL  ║
║                                                              ║
╠══════════════════════════════════════════════════════════════╣
║  Worker Scaling                                              ║
║  ─────────────                                               ║
║  • Fixed-size clusters are preferred for low-latency        ║
║    streams (avoids node-addition overhead during backlog)   ║
║  • Enhanced Autoscaling (EAS) for unpredictable volume:     ║
║    scales based on backlog and task execution times          ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================================================
# Section 3: The Iterative Tuning Feedback Loop
# ============================================================================
# This section implements a metrics collector that produces tuning
# recommendations based on real-time streaming performance.
# ============================================================================

print("="*60)
print("Section 3: Iterative Tuning Feedback Loop")
print("="*60)


class TuningAdvisorListener(StreamingQueryListener):
    """
    Collects batch metrics and produces tuning recommendations.
    In production, these recommendations would be logged to a
    Delta table for historical trend analysis.
    """

    def __init__(self):
        self.batch_metrics = []

    def onQueryStarted(self, event):
        self.batch_metrics = []
        print(f"\n[TUNING] Monitoring started for query: {event.name}")

    def onQueryProgress(self, event):
        progress = event.progress
        durations = progress.durationMs or {}

        metric = {
            "batch_id": progress.batchId,
            "input_rows_per_sec": progress.inputRowsPerSecond,
            "processed_rows_per_sec": progress.processedRowsPerSecond,
            "num_input_rows": progress.numInputRows,
            "trigger_execution_ms": durations.get("triggerExecution", 0),
            "add_batch_ms": durations.get("addBatch", 0),
            "get_batch_ms": durations.get("getBatch", 0),
            "wal_commit_ms": durations.get("commitOffsets", 0),
        }
        self.batch_metrics.append(metric)

    def onQueryTerminated(self, event):
        self._produce_recommendations()

    def _produce_recommendations(self):
        """Analyze collected metrics and produce tuning advice."""
        if len(self.batch_metrics) < 3:
            print("[TUNING] Not enough batches for analysis.")
            return

        print(f"\n{'='*60}")
        print("TUNING RECOMMENDATIONS")
        print(f"{'='*60}")
        print(f"Analyzed {len(self.batch_metrics)} batches\n")

        # ── Throughput analysis ──
        avg_input = sum(m["input_rows_per_sec"]
                        for m in self.batch_metrics) / len(self.batch_metrics)
        avg_processed = sum(m["processed_rows_per_sec"]
                            for m in self.batch_metrics) / len(self.batch_metrics)

        print(f"[THROUGHPUT]")
        print(f"  Avg input rate    : {avg_input:.1f} rows/sec")
        print(f"  Avg processing rate: {avg_processed:.1f} rows/sec")

        if avg_input > 0 and avg_processed > 0:
            ratio = avg_processed / avg_input
            if ratio < 0.8:
                print(f"  ⚠ Processing at {ratio:.0%} of input rate — LAGGING")
                print(f"  → Horizontal: Increase num_workers")
                print(f"  → Vertical: Upgrade node_type_id for more CPU/memory")
            elif ratio > 2.0:
                print(f"  ✓ Processing at {ratio:.0%} of input rate — OVER-PROVISIONED")
                print(f"  → Consider reducing instance size to save costs")
            else:
                print(f"  ✓ Processing at {ratio:.0%} of input rate — HEALTHY")

        # ── Duration analysis ──
        avg_trigger = sum(m["trigger_execution_ms"]
                          for m in self.batch_metrics) / len(self.batch_metrics)
        avg_add_batch = sum(m["add_batch_ms"]
                            for m in self.batch_metrics) / len(self.batch_metrics)

        print(f"\n[LATENCY]")
        print(f"  Avg trigger execution : {avg_trigger:.0f} ms")
        print(f"  Avg addBatch duration : {avg_add_batch:.0f} ms")

        trigger_interval_ms = 5000  # our configured trigger interval
        if avg_trigger > trigger_interval_ms * 0.9:
            print(f"  ⚠ Trigger execution ({avg_trigger:.0f}ms) is ≥90% of "
                  f"trigger interval ({trigger_interval_ms}ms)")
            print(f"  → Pipeline cannot keep up — scale up or optimize query")

        if avg_add_batch > avg_trigger * 0.8:
            print(f"  → addBatch dominates — bottleneck is sink or computation")
        else:
            print(f"  → Overhead (scheduling, planning) is significant")

        # ── Configuration suggestions ──
        print(f"\n[SUGGESTED databricks.yml ADJUSTMENTS]")
        print(f"""
  job_clusters:
    - job_cluster_key: streaming_cluster
      new_cluster:
        # Adjust based on throughput analysis above
        num_workers: <increase if lagging, decrease if over-provisioned>
        node_type_id: <compute-optimized for stateless, memory-optimized for stateful>
        spark_conf:
          spark.sql.shuffle.partitions: "<align to total task slots>"
          # Enable RocksDB for stateful queries with large state
          spark.sql.streaming.stateStore.providerClass: >-
            org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
        runtime_engine: PHOTON  # Enable for SQL-heavy workloads
""")


tuning_listener = TuningAdvisorListener()
spark.streams.addListener(tuning_listener)

# ── Run a sample streaming query to collect metrics ──
rate_stream = spark.readStream \
    .format("rate-micro-batch") \
    .option("rowsPerBatch", 500) \
    .option("numPartitions", 4) \
    .load()

enriched = rate_stream.select(
    col("timestamp").alias("event_time"),
    (col("value") % 50).alias("user_id"),
    (col("value") * 1.23).cast("double").alias("revenue")
)

# Stateful aggregation to generate representative metrics
windowed = enriched \
    .withWatermark("event_time", "10 seconds") \
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("user_id")
    ) \
    .agg(
        count("*").alias("event_count"),
        _sum("revenue").alias("total_revenue")
    )

checkpoint_dir = "/tmp/ch9_tuning_feedback"
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

query = windowed.writeStream \
    .queryName("ch9_tuning_feedback") \
    .format("memory") \
    .outputMode("update") \
    .option("checkpointLocation", checkpoint_dir) \
    .trigger(processingTime="5 seconds") \
    .start()

print("[INFO] Collecting metrics for tuning analysis...")
time.sleep(30)

query.stop()

# ============================================================================
# Section 4: CPU Headroom and Right-Sizing
# ============================================================================

print("\n" + "="*60)
print("Section 4: Long-Term Right-Sizing")
print("="*60)

print("""
[GUIDE] CPU Headroom Targets:

  Utilization    Status              Action
  ───────────    ──────              ──────
  < 30%          Over-provisioned    Reduce instance size or worker count
  30% – 60%     Ideal (with burst   Monitor during peak hours
                  headroom)
  60% – 70%     Sweet spot          Good balance of cost and resilience
  70% – 90%     High utilization    Limited burst capacity; watch for spikes
  > 90%         Saturated           Scale up immediately; backlog likely

[GUIDE] Right-Sizing Review Cadence:
  • Weekly during initial deployment
  • Monthly for stable production streams
  • After any major data volume change or schema evolution
  • Always review cost-per-DBU alongside throughput metrics
""")

# ============================================================================
# Cleanup
# ============================================================================
spark.streams.removeListener(tuning_listener)
print("\n[INFO] Resource allocation tuning demonstrations complete.")

spark.stop()
