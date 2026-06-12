# ============================================================================
# Real-Time Mode: Simple Streaming Aggregation
# ============================================================================
# This example demonstrates the simplest possible Real-Time Mode pipeline:
# a rate source → groupBy aggregation → console sink, using the
# trigger(realTime="...") API.
#
# Unlike the stateful example (which uses transformWithState for custom
# per-key logic), this example uses standard Spark aggregation operators
# (groupBy + count) — the minimal code needed to see RTM in action.
#
# PREREQUISITES:
#   - Databricks Runtime 16.4 LTS or later
#   - Dedicated (formerly single user) cluster with:
#       - Photon acceleration DISABLED
#       - Autoscaling DISABLED
#       - Spot instances DISABLED
#       - Spark config: spark.databricks.streaming.realTimeMode.enabled true
#   - Task slots must equal or exceed total tasks across all query stages
#   - Output mode must be "update" (only mode supported in RTM)
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("RealTimeSimpleExample").getOrCreate()

# ============================================================================
# Step 1: Configure partitions for Real-Time Mode
# ============================================================================
# RTM requires dedicated task slots for every partition across all stages.
# The default of 200 shuffle partitions would require a very large cluster.
# Reduce to fit within available task slots:
#   total slots needed >= source partitions + shuffle partitions (per stage)
spark.conf.set("spark.sql.shuffle.partitions", "4")

# ============================================================================
# Step 2: Create a streaming source
# ============================================================================
# The rate source generates synthetic rows with (timestamp, value) columns.
# In production, this would typically be a Kafka or Kinesis source.
source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 10) \
    .option("numPartitions", 2) \
    .load()

# ============================================================================
# Step 3: Simple aggregation — count events per key
# ============================================================================
# Derive a key column and perform a running count per key.
# In Real-Time Mode, each incoming record is processed individually
# and the aggregation state is updated immediately, giving sub-second
# latency compared to micro-batch mode where records are batched.
keyed_df = source_df.withColumn(
    "device", col("value").cast("long") % 5
)

agg_df = keyed_df.groupBy("device").count()

# ============================================================================
# Step 4: Start the streaming query with Real-Time Mode trigger
# ============================================================================
# The "5 minutes" parameter is the CHECKPOINT INTERVAL — how often Spark
# saves progress to the checkpoint location. It is NOT a batch interval.
# RTM processes records continuously, one at a time.
query = (
    agg_df.writeStream
      .outputMode("update")
      .trigger(realTime="5 minutes")
      .format("console")
      .option("checkpointLocation", "/tmp/rtm_simple/checkpoints")
      .start()
)

# Standard micro-batch fallback (uncomment if RTM cluster is not available):
# query = (
#     agg_df.writeStream
#       .outputMode("update")
#       .format("console")
#       .option("checkpointLocation", "/tmp/rtm_simple/checkpoints")
#       .start()
# )

query.awaitTermination()
