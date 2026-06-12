from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("ForeachBatchMergeExample").getOrCreate()

# ============================================================
# Setup: Create the target Delta table for active sessions
# ============================================================

sessions_path = "/tmp/foreachbatch_example/active_sessions"
checkpoint_path = "/tmp/foreachbatch_example/checkpoints"

# Define the schema for the target table
sessions_schema = StructType([
    StructField("session_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("start_time", TimestampType(), True),
    StructField("last_updated_time", TimestampType(), True),
    StructField("is_active", BooleanType(), True)
])

# Create an empty Delta table if it doesn't exist
spark.createDataFrame([], sessions_schema) \
    .write.format("delta").mode("ignore").save(sessions_path)

# ============================================================
# Define the foreachBatch function with Delta MERGE
# ============================================================

def update_active_sessions(micro_batch_df: DataFrame, batch_id: int):
    print(f"Processing batch {batch_id} with MERGE...")
    target_table = DeltaTable.forPath(spark, sessions_path)

    # IMPORTANT: Deduplicate the micro-batch by session_id before merging.
    # A single micro-batch can contain multiple events for the same session_id.
    # Delta MERGE requires at most one source row per target row, otherwise it
    # throws DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE.
    # We keep the row with the latest event_timestamp for each session.
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number

    window_spec = Window.partitionBy("session_id").orderBy(col("event_timestamp").desc())
    deduped_df = micro_batch_df.withColumn("_row_num", row_number().over(window_spec)) \
        .filter(col("_row_num") == 1) \
        .drop("_row_num")

    # We add a 'latest_event_time' column for the merge logic
    updates_with_event_time = deduped_df.withColumn(
        "latest_event_time", col("event_timestamp")
    )

    # The MERGE statement with three clauses
    target_table.alias("target").merge(
        updates_with_event_time.alias("source"),
        "target.session_id = source.session_id"
    ) \
    .whenMatchedUpdate(
        set={
            # If we see the session again, update its last active timestamp
            "last_updated_time": "source.latest_event_time"
        }
    ) \
    .whenNotMatchedInsert(
        values={
            # If the session is new, insert it and set start/last times
            "session_id": "source.session_id",
            "user_id": "source.user_id",
            "start_time": "source.latest_event_time",
            "last_updated_time": "source.latest_event_time",
            "is_active": lit(True)  # Mark the new session as active
        }
    ) \
    .whenNotMatchedBySourceUpdate(
        # If a session in our table wasn't in the source batch,
        # and it's old, mark it as inactive.
        condition="target.last_updated_time < (current_timestamp() - INTERVAL '30 minutes')",
        set={"is_active": lit(False)}
    ) \
    .execute()

# ============================================================
# Create a streaming source and run the pipeline
# ============================================================

# Use the rate source to simulate session update events
source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 5) \
    .load()

# Simulate session updates: session_id, user_id, event_timestamp
session_updates_df = source_df.selectExpr(
    "CONCAT('session-', CAST(value % 10 AS STRING)) AS session_id",
    "CONCAT('user-', CAST(value % 5 AS STRING)) AS user_id",
    "timestamp AS event_timestamp"
)

# Define the streaming query using foreachBatch
streaming_query = session_updates_df.writeStream \
    .foreachBatch(update_active_sessions) \
    .outputMode("update") \
    .option("checkpointLocation", checkpoint_path) \
    .start()

streaming_query.awaitTermination()
