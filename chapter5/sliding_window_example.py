from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import os, shutil, json
# Create Spark session
spark = SparkSession.builder.appName("SlidingWindow_NoWatermark").getOrCreate()

# Define schema
schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("ts", TimestampType(), True)
])


# Define directories
input_dir = "/tmp/sliding_window_input"
checkpoint_dir = "/tmp/sliding_window_checkpoint"


# Clean up old data
for d in [input_dir, checkpoint_dir]:
    if os.path.exists(d):
        shutil.rmtree(d)
os.makedirs(input_dir, exist_ok=True)


# Sample input data (valid JSON lines)
events = [
    {"sensor_id": "s1", "temperature": 22.5, "humidity": 55.0, "ts": "2023-01-01T10:00:10"},
    {"sensor_id": "s2", "temperature": 21.0, "humidity": 58.2, "ts": "2023-01-01T10:01:30"},
    {"sensor_id": "s3", "temperature": 20.5, "humidity": 60.0, "ts": "2023-01-01T10:02:15"},
    {"sensor_id": "s1", "temperature": 22.8, "humidity": 54.8, "ts": "2023-01-01T10:03:00"},
    {"sensor_id": "s4", "temperature": 24.0, "humidity": 49.5, "ts": "2023-01-01T10:04:40"},
    {"sensor_id": "s2", "temperature": 21.6, "humidity": 57.0, "ts": "2023-01-01T10:05:20"},
    {"sensor_id": "s3", "temperature": 20.0, "humidity": 61.0, "ts": "2023-01-01T10:06:05"},
    {"sensor_id": "s5", "temperature": 18.3, "humidity": 70.0, "ts": "2023-01-01T10:07:50"}
]
# Write sample data to input directory
with open(os.path.join(input_dir, "batch1.json"), "w") as f:
    for e in events:
        f.write(json.dumps(e) + "\n")

# Read streaming data
df = spark.readStream.schema(schema).json(input_dir)

# IMPORTANT: WATERMARK OMITTED FOR DEMONSTRATION SIMPLICITY
# This example does NOT use .withWatermark() to keep the code simple for learning.
# However, in PRODUCTION, you MUST add a watermark when using sliding windows:
#
#   df = df.withWatermark("ts", "10 minutes")
#
# Without a watermark, Spark retains state for ALL overlapping windows indefinitely,
# leading to unbounded memory growth and eventual OOM errors. The watermark tells
# Spark: "discard state for windows older than X minutes" so state can be cleaned up.
#
# For production sliding windows, always add withWatermark() BEFORE groupBy().

# Apply sliding window aggregation (5-min window, slides every 1 minute)
agg_df = (
    df.groupBy(window(col("ts"), "5 minutes", "1 minute"))
      .agg(count("*").alias("event_count"))
      .selectExpr("window.start as window_start", "window.end as window_end", "event_count")
)


# Write output to console
query = (
    agg_df.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", checkpoint_dir)
        .start()
)


print("Sliding window query started. Add more JSON files to /tmp/sliding_window_input to see updates.")
query.awaitTermination()
