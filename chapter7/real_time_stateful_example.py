# ============================================================================
# Real-Time Mode: Per-Key Running Count with transformWithState
# ============================================================================
# PREREQUISITES:
#   - Databricks Runtime 16.4 LTS or later
#   - Dedicated (formerly single user) cluster with:
#       - Photon acceleration DISABLED
#       - Autoscaling DISABLED
#       - Spot instances DISABLED
#       - Spark config: spark.databricks.streaming.realTimeMode.enabled true
#   - Task slots must equal or exceed total tasks across all query stages
#   - Output mode must be "update" (only mode supported in RTM)
#   - The trigger(realTime="...") is a Databricks-specific extension
#
# This example demonstrates stateful processing in Real-Time Mode using
# transformWithState. In RTM, handleInputRows receives exactly ONE row
# per invocation (record-at-a-time execution), unlike micro-batch mode
# where it receives an iterator of all rows in the batch.
# ============================================================================

from pyspark.sql import SparkSession, Row
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import StructType, StructField, StringType, LongType
from typing import Iterator

spark = SparkSession.builder.appName("RealTimeStatefulExample").getOrCreate()

# ============================================================================
# Step 1: Define the StatefulProcessor
# ============================================================================
# RunningCount maintains a per-key counter in state. Each time a new event
# arrives for a key, the counter is incremented and the updated count is
# emitted downstream.

class RunningCount(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        # State contains a single value: the running count per key
        self.count = handle.getValueState(
            "count",
            StructType([StructField("count", LongType())])
        )

    def handleInputRows(
        self, key, rows: Iterator[Row], timerValues
    ) -> Iterator[Row]:
        # In Real-Time Mode: exactly one row per invocation.
        # In micro-batch mode: an iterator of all rows in the batch.
        # Using next(rows) works for both — it processes the first row.
        row = next(rows)
        k = row[0]  # key column
        current = self.count.get()
        new_count = (0 if current is None else current[0]) + 1
        self.count.update((new_count,))
        yield Row(key=k, count=new_count)

    def close(self) -> None:
        pass

# ============================================================================
# Step 2: Define the output schema and apply the processor
# ============================================================================
output_schema = StructType([
    StructField("key", StringType()),
    StructField("count", LongType()),
])

# Create a streaming source to simulate incoming keyed events
# In production, this would be a Kafka or Kinesis source
#
# IMPORTANT: For Real-Time Mode, reduce shuffle partitions so that
# total task slots >= source partitions + shuffle partitions (per stage).
# The default of 200 shuffle partitions will require a very large cluster.
spark.conf.set("spark.sql.shuffle.partitions", "4")

source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 5) \
    .option("numPartitions", 2) \
    .load()

# Simulate keyed events: key column + value column
input_df = source_df.selectExpr(
    "CONCAT('key-', CAST(value % 5 AS STRING)) AS key",
    "value"
)

stateful_df = (
    input_df
      .groupBy("key")
      .transformWithState(
          statefulProcessor=RunningCount(),
          outputStructType=output_schema,
          outputMode="Update",
          timeMode="processingTime",
      )
)

# ============================================================================
# Step 3: Start the streaming query
# ============================================================================
# In Real-Time Mode, use trigger(realTime="<checkpoint-interval>") to enable
# the RTM engine. The checkpoint interval (e.g., "5 minutes") controls how
# often Spark checkpoints progress — it is NOT a micro-batch interval.
# RTM processes records continuously, one at a time, without batching.

# Real-Time Mode — uses trigger(realTime="5 minutes") to enable
# continuous record-at-a-time processing on an RTM-enabled cluster.
query = (
    stateful_df.writeStream
      .outputMode("update")
      .trigger(realTime="5 minutes")
      .format("console")
      .option("checkpointLocation", "/tmp/rtm_stateful/checkpoints")
      .start()
)

# Standard micro-batch fallback (uncomment if RTM cluster is not available):
# query = (
#     stateful_df.writeStream
#       .outputMode("update")
#       .format("console")
#       .option("checkpointLocation", "/tmp/rtm_stateful/checkpoints")
#       .start()
# )

query.awaitTermination()
