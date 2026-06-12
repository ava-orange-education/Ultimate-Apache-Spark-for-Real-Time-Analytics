# tumbling_sensors.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, count, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import os, shutil

spark = SparkSession.builder.appName("TumblingWindowSensors").getOrCreate()

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temp", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("ts", TimestampType(), True)
])

input_dir = "/tmp/sensor_input_tumbling"
checkpoint_dir = "/tmp/sensor_checkpoint_tumbling"

# Cleanup for repeatable runs (local testing)
for d in (input_dir, checkpoint_dir):
    if os.path.exists(d):
        shutil.rmtree(d)
os.makedirs(input_dir, exist_ok=True)

# Initial batch file with sensor events
data1 = """
{"sensor_id":"s1","temp":22.5,"humidity":55.0,"ts":"2023-01-01T10:01:10"}
{"sensor_id":"s2","temp":21.0,"humidity":58.2,"ts":"2023-01-01T10:02:35"}
{"sensor_id":"s1","temp":22.7,"humidity":54.5,"ts":"2023-01-01T10:03:00"}
{"sensor_id":"s3","temp":19.9,"humidity":65.1,"ts":"2023-01-01T10:05:20"}
{"sensor_id":"s2","temp":21.4,"humidity":57.5,"ts":"2023-01-01T10:07:50"}
{"sensor_id":"s4","temp":24.0,"humidity":50.0,"ts":"2023-01-01T10:09:10"}
{"sensor_id":"s1","temp":22.1,"humidity":55.8,"ts":"2023-01-01T10:10:05"}
{"sensor_id":"s5","temp":18.3,"humidity":70.0,"ts":"2023-01-01T10:11:30"}
"""
with open(os.path.join(input_dir, "batch1.json"), "w") as f:
    f.write(data1)

# Streaming read
df = spark.readStream.schema(schema).json(input_dir)
# Tumbling window aggregation (10-minute windows)
# withWatermark("ts", "20 minutes") serves two purposes:
#   1. Allows events arriving up to 20 minutes late to still be included
#      in their correct window (late data tolerance)
#   2. Instructs Spark to clear state for any window whose end time is
#      more than 20 minutes behind the maximum observed event time,
#      preventing unbounded state growth and memory exhaustion.
# Note: The watermark threshold (20 min) is intentionally larger than
# the window size (10 min) to ensure windows have enough time to
# accumulate late-arriving events before their state is discarded.
agg = (df
       .withWatermark("ts", "20 minutes")
       .groupBy(window(col("ts"), "10 minutes"))
       .agg(
           count("*").alias("event_count"),
           avg("temp").alias("avg_temp")
       )
      )

# -------------------------------------------------------------------------
# OUTPUT MODE NOTE:
#
# "complete" mode (used here for local demo):
#   Rewrites the ENTIRE aggregation result to the sink on every micro-batch.
#   Easy to read in a console demo as it always shows all windows.
#   NOT suitable for production: as the stream runs, the output grows
#   indefinitely, consuming increasing memory and eventually crashing the job.
#
# "update" mode (recommended for production):
#   Writes ONLY the rows that changed in the current micro-batch.
#   Output size stays proportional to activity per batch, not total history.
#   Use this for production monitoring dashboards and Delta Lake sinks.
#
# "append" mode:
#   Writes only rows that are finalized and will not change again.
#   For windowed aggregations, this requires a watermark to know when
#   a window is complete. Rows appear only after the window closes.
#   Use this when downstream systems require immutable, finalized records.
# -------------------------------------------------------------------------

# For local demo: complete mode shows all windows on every batch
query = (agg.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", False)
         .option("checkpointLocation", checkpoint_dir)
         .start()
)

# Production alternative using update mode:
# query = (agg.writeStream
#          .outputMode("update")      # Only changed rows per micro-batch
#          .format("delta")           # Persistent, queryable sink
#          .option("checkpointLocation", "s3a://bucket/checkpoints/sensors/")
#          .option("path", "s3a://bucket/delta/sensor_windows/")
#          .start()
# )

print("Tumbling sensors query started. Drop additional JSON files into:", input_dir)

# -------------------------------------------------------------------------
# NOTE: Choosing the Right Output Mode for Windowed Aggregations
#
# The output mode controls how much data Spark writes to the sink on each
# micro-batch. For windowed aggregations, the choice has significant
# performance and correctness implications:
#
#   complete  Rewrites all aggregated rows on every micro-batch.
#             Good for: Console demos, small result sets.
#             Avoid in production: Output grows with every new window,
#             eventually exhausting memory and storage.
#
#   update    Writes only rows whose values changed in this micro-batch.
#             Good for: Production monitoring, Delta Lake sinks, dashboards.
#             Output size stays proportional to activity, not total history.
#
#   append    Writes only finalized rows that will never change again.
#             Requires a watermark to determine when a window is complete.
#             Good for: Downstream systems that require immutable records.
#             Trade-off: Results appear only after the window closes, adding
#             latency equal to the watermark threshold.
#
# For the sensor monitoring use case in this example, "update" is the
# correct production choice. It ensures the sink receives updated window
# counts as new events arrive, without re-sending the entire history of
# all sensor windows on every micro-batch.
# -------------------------------------------------------------------------

# -------------------------------------------------------------------------
# Flattening Window Columns for Downstream Use
# -------------------------------------------------------------------------
# Extract window.start and window.end into separate columns
# This is essential when writing results to a database table or Delta sink
# flattened_agg = agg.select(
#     col("window.start").alias("window_start"),  # Window start timestamp
#     col("window.end").alias("window_end"),       # Window end timestamp
#     col("event_count"),
#     col("avg_temp")
# )
# The flattened output is much easier to store and query:
# +-------------------+-------------------+-----------+------------------+
# |window_start       |window_end         |event_count|avg_temp          |
# +-------------------+-------------------+-----------+------------------+
# |2023-01-01 10:00:00|2023-01-01 10:10:00|6          |21.766666666666666|
# |2023-01-01 10:10:00|2023-01-01 10:20:00|2          |20.200000000000003|
# +-------------------+-------------------+-----------+------------------+

# Use flattened_agg in your writeStream instead of agg
# query = (flattened_agg.writeStream
#          .outputMode("complete")
#          .format("console")
#          .option("truncate", False)
#          .option("checkpointLocation", checkpoint_dir)
#          .start()
# )

query.awaitTermination()
