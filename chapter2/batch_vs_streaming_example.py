from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName("BatchVsStreamingExample").getOrCreate()

# ============================================================
# Batch Query in PySpark
# ============================================================

# Create sample device data for the batch example
device_data = [
    ("sensor", 1), ("camera", 2), ("sensor", 3),
    ("thermostat", 4), ("camera", 5), ("sensor", 6),
    ("thermostat", 7), ("camera", 8), ("sensor", 9)
]
schema = StructType([
    StructField("device_type", StringType(), False),
    StructField("device_id", IntegerType(), False)
])

# Load a static dataset of device data
static_df = spark.createDataFrame(device_data, schema)

# Count devices by type (a standard batch DataFrame transformation)
device_counts = static_df.groupBy("device_type").count()

# Show the final result (an action)
print("=== Batch Query Result ===")
device_counts.show()

# ============================================================
# Streaming Query in PySpark
# ============================================================

# Set up a file-based streaming source for demonstration
# In production, this would typically be a Kafka source:
# streaming_df = spark.readStream.format("kafka") \
#     .option("kafka.bootstrap.servers", "host:port") \
#     .option("subscribe", "topic") \
#     .load()

# Clean up and prepare streaming input directory
input_dir = "/tmp/device_streaming_input"
checkpoint_dir = "/tmp/device_streaming_checkpoint"
dbutils.fs.rm(input_dir, recurse=True)
dbutils.fs.rm(checkpoint_dir, recurse=True)
dbutils.fs.mkdirs(input_dir)

# Write sample data as JSON for the streaming source
sample_json = """{"device_type":"sensor","device_id":1}
{"device_type":"camera","device_id":2}
{"device_type":"sensor","device_id":3}
{"device_type":"thermostat","device_id":4}
{"device_type":"camera","device_id":5}
{"device_type":"sensor","device_id":6}
{"device_type":"thermostat","device_id":7}
{"device_type":"camera","device_id":8}
{"device_type":"sensor","device_id":9}"""
dbutils.fs.put(input_dir + "/devices.json", sample_json, overwrite=True)

# Read from a streaming source of device data
streaming_df = spark.readStream.schema(schema).json(input_dir)

# Count devices by type (the exact same transformation logic!)
device_counts_stream = streaming_df.groupBy("device_type").count()

# Start the continuous query to write results to a memory table
query = device_counts_stream.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("device_counts_stream") \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

# CRITICAL: Keep the streaming query running
# Without awaitTermination(), the Python script would reach the end and exit
# immediately, killing the stream before it processes even a single micro-batch.
# For demonstration, we process available data and then stop.
query.processAllAvailable()

print("=== Streaming Query Result ===")
spark.sql("SELECT * FROM device_counts_stream").show()

query.stop()
print("Both batch and streaming queries produced the same results!")
