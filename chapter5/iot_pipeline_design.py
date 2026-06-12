from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    window, avg, col, to_json, struct, from_json
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

# Initialize Spark Session
# -------------------------------------------------------------------------
# RocksDB is recommended as the state store for this pipeline due to the
# 30-minute sliding window which creates 30 concurrent state objects per
# device. With thousands of IoT sensors, the default in-memory state store
# can exhaust the JVM heap. RocksDB spills state to disk, keeping memory
# usage bounded.
# See Chapter X for RocksDB setup and JAR dependency instructions.
# -------------------------------------------------------------------------


spark = SparkSession.builder \
    .appName("IoTPipelineDesign") \
    .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
    ) \
    .getOrCreate()

# 1. Read from Kafka
inputStream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host1:port1,host2:port2") \
    .option("subscribe", "iot-sensors") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json")

# 2. Parse the JSON payload into a structured DataFrame
sensor_schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True)
])

parsedStream = inputStream \
    .select(from_json(col("json"), sensor_schema).alias("data")) \
    .select("data.*")

# 3. Apply watermark based on event time
# -------------------------------------------------------------------------
# WATERMARK SIZING: The watermark must be >= the largest window duration in
# the pipeline. We use 30 minutes to match the sliding window below. This
# ensures that late-arriving events are not dropped while they still belong
# to an active window.
#
# A smaller watermark (e.g., 15 minutes) would reduce state size but would
# silently drop events arriving 15-30 minutes late, even if those events
# fall within still-open 30-minute windows. Only reduce the watermark if
# you have measured that your sensors rarely exceed that lateness threshold
# and you accept the data completeness tradeoff.
#
# withWatermark() must be called BEFORE groupBy() for state pruning to work.
# -------------------------------------------------------------------------
streamWithWatermark = parsedStream.withWatermark("event_time", "30 minutes")

# -------------------------------------------------------------------------
# MULTI-QUERY ARCHITECTURE
#
# This pipeline derives two stateful aggregations from the same Kafka topic.
# Each writeStream.start() below creates an independent streaming query
# that reads from Kafka separately.
#
# WHY NOT foreachBatch?
# Windowed aggregations (groupBy + window + agg) are STATEFUL operations —
# Spark must maintain intermediate state across micro-batches to compute
# correct results for windows that span multiple batches. Inside
# foreachBatch, each micro-batch is a regular batch DataFrame, and
# groupBy(window(...)).agg(...) becomes a STATELESS batch operation that
# only sees data within that single micro-batch. This produces incorrect
# partial results for every window that spans batch boundaries.
#
# WHY NOT .persist()?
# .persist() on a streaming DataFrame does NOT share data across
# independent streaming queries. Each query processes micro-batches
# independently; .persist() only affects caching within a single
# query's execution plan.
#
# The correct approach is two independent streaming queries. Kafka
# natively supports multiple consumer groups reading the same topic
# concurrently with no performance penalty. Each query maintains its
# own stateful window aggregation correctly across micro-batches.
# -------------------------------------------------------------------------


# =========================================================================
# Query 1: 5-minute tumbling window for average temperature
# =========================================================================
# State overhead: 1 state object per device per active window.
# With a 5-minute tumbling window and 30-minute watermark, at most
# ~6 windows are active per device at any time (30 min / 5 min).
tumblingAvgTemp = streamWithWatermark \
    .groupBy(
        col("device_id"),
        window("event_time", "5 minutes")
    ) \
    .agg(avg("temperature").alias("avg_temp"))

# "append" mode emits each window's result ONCE after the watermark passes
# the window's end time, guaranteeing the result is final.
# Use "update" mode instead if you need intermediate results as they change.
tempQuery = tumblingAvgTemp.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "s3a://bucket/checkpoints/temp_agg/") \
    .start()
# =========================================================================
# Query 2: 30-minute sliding window for average pressure -> Kafka alerts
# =========================================================================
# STATE WARNING: A 30-minute window with a 1-minute slide creates
# 30 concurrent state objects per device (window_size / slide_interval).
# For a fleet of 10,000 sensors, this is 300,000 concurrent state objects.
# RocksDB (configured above) is strongly recommended to prevent JVM heap
# exhaustion. Without it, this aggregation will cause OOM errors at scale.
slidingAvgPressure = streamWithWatermark \
    .groupBy(
        col("device_id"),
        window("event_time", "30 minutes", "1 minute")
    ) \
    .agg(avg("pressure").alias("avg_pressure"))

# -------------------------------------------------------------------------
# KAFKA SINK: Requires a 'value' column (StringType or BinaryType).
# We serialize all output columns into a single JSON string named 'value'.
# Missing this step causes an AnalysisException at query start time.
# An optional 'key' column routes records to Kafka partitions by device.
# -------------------------------------------------------------------------
pressureAlerts = slidingAvgPressure \
    .filter(col("avg_pressure") > 150.0) \
    .select(
        col("device_id").alias("key"),      # Already StringType, no cast needed
        to_json(struct(
            col("device_id"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("avg_pressure")
        )).alias("value")
    )

alertQuery = pressureAlerts.writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host1:port1,host2:port2") \
    .option("topic", "pressure-alerts") \
    .option("checkpointLocation", "s3a://bucket/checkpoints/pressure_alerts/") \
    .start()

# Block until either query terminates or fails.
# awaitAnyTermination() returns as soon as any one query stops, allowing
# the application to detect failures in either pipeline.
spark.streams.awaitAnyTermination()
