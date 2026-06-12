# ============================================================================
# Real-Time Accuracy Monitoring with Stream-Stream Joins
# ============================================================================
# This example demonstrates online model evaluation by joining two streams:
#
#   1. Predictions stream – model predictions with event_time
#   2. Labels stream      – ground truth labels arriving later
#
# A stream-stream join with watermarks matches predictions to their true
# labels within a time window. Rolling accuracy is computed over a sliding
# window to detect model degradation in real time.
#
# This pattern solves the "Delayed Label Problem": ground truth often
# arrives minutes or hours after the prediction was made. Watermarks
# ensure that Spark retains enough state to match late-arriving labels.
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - This example runs locally using rate sources and simulated data
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, expr, window, when, lit, current_timestamp,
    from_json, rand
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)

spark = SparkSession.builder \
    .appName("RealtimeAccuracyMonitoring") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Step 1: Simulate a Predictions stream
# ============================================================================
# In production, this would come from a Kafka topic where the streaming
# inference job publishes predictions.
print("=" * 60)
print("Simulating predictions and labels streams")
print("=" * 60)

# Generate predictions stream using rate source
preds_raw = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 3) \
    .load()

preds_df = preds_raw.select(
    col("value").cast("string").alias("transaction_id"),
    col("timestamp").alias("event_time"),
    # Simulate model predictions: mostly correct (80%), some wrong
    when(rand() < 0.8,
         when(col("value") % 2 == 0, lit(0)).otherwise(lit(1))
    ).otherwise(
         when(col("value") % 2 == 0, lit(1)).otherwise(lit(0))
    ).alias("prediction")
)

# ============================================================================
# Step 2: Simulate a Labels stream (ground truth arriving with delay)
# ============================================================================
# In production, this comes from a separate Kafka topic where verified
# labels are published after manual review or system confirmation.
labels_raw = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 3) \
    .load()

labels_df = labels_raw.select(
    col("value").cast("string").alias("transaction_id"),
    # Labels arrive slightly after predictions (simulated with same timestamp
    # since both rate sources start together)
    col("timestamp").alias("event_time"),
    # Ground truth: even transaction_ids are class 0, odd are class 1
    when(col("value") % 2 == 0, lit(0)).otherwise(lit(1)).alias("actual_label")
)

# ============================================================================
# Step 3: Apply watermarks to both streams
# ============================================================================
# Watermarks define how long Spark retains state for late-arriving events.
# Here we allow labels to arrive up to 1 minute after the prediction.
preds_with_wm = preds_df.withWatermark("event_time", "1 minute").alias("p")
labels_with_wm = labels_df.withWatermark("event_time", "1 minute").alias("l")

# ============================================================================
# Step 4: Stream-stream join on transaction_id with time range condition
# ============================================================================
# The join matches predictions with labels that arrive within a time window.
# This resolves column ambiguity by using aliases and explicit selection.
evaluation_df = preds_with_wm.join(
    labels_with_wm,
    expr("""
        p.transaction_id = l.transaction_id AND
        l.event_time >= p.event_time AND
        l.event_time <= p.event_time + interval 1 minute
    """)
).select(
    col("p.transaction_id").alias("transaction_id"),
    col("p.prediction"),
    col("l.actual_label"),
    col("p.event_time").alias("event_time")
)

# ============================================================================
# Step 5: Compute rolling accuracy over a sliding window
# ============================================================================
# Window: 30-second windows sliding every 10 seconds
# Accuracy = correct predictions / total predictions
metrics_stream = evaluation_df \
    .withColumn("is_correct", expr("CAST(prediction = actual_label AS INT)")) \
    .groupBy(window(col("event_time"), "30 seconds", "10 seconds")) \
    .agg(
        expr("count(*)").alias("total"),
        expr("sum(is_correct)").alias("correct"),
        expr("sum(is_correct) / count(*)").alias("accuracy")
    )

# ============================================================================
# Step 6: Write accuracy metrics to console
# ============================================================================
# In production, you would write to a Delta table or monitoring dashboard
# and trigger alerts when accuracy drops below a threshold (e.g., 0.80).
# NOTE: Stream-stream joins require "append" output mode. Results appear
# only after the watermark passes the window boundary, which means there
# is an inherent delay equal to the watermark duration before metrics emit.
query = metrics_stream \
    .writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

print("\nStreaming accuracy monitoring started.")
print("Watching for accuracy drops in sliding 30-second windows...")
print("Expected accuracy ~80% (simulated 20% error rate)")
print("Press Ctrl+C to stop.\n")

try:
    query.awaitTermination(timeout=60)
except KeyboardInterrupt:
    pass
finally:
    query.stop()
    print("\nStreaming query stopped.")

spark.stop()
