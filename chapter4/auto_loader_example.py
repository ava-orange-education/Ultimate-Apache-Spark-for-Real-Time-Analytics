from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("AutoLoaderExample").getOrCreate()

# Input directory in cloud storage (e.g., S3, ADLS Gen2, GCS)
input_cloud_path = "/tmp/streaming_cloud_files/event_logs"

# Checkpoint location for the streaming query
checkpoint_path = "/tmp/streaming_cloud_files/checkpoints/auto_loader"

# Schema location for Auto Loader's schema inference/evolution
schema_location = "/tmp/streaming_cloud_files/schema_inference"

# Create a streaming DataFrame using Auto Loader
auto_loader_df = spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.format", "json") \
    .option("cloudFiles.schemaLocation", schema_location) \
    .option("cloudFiles.inferColumnTypes", "true") \
    .option("cloudFiles.maxFilesPerTrigger", 5) \
    .load(input_cloud_path)
    # Options for file notification mode (example for AWS SQS/S3):
    # .option("cloudFiles.useNotifications", "true") \
    # .option("cloudFiles.region", "us-east-1") \
    # .option("cloudFiles.queueUrl", "https://sqs.us-east-1.amazonaws.com/...") \

print(f"Auto Loader monitoring: {input_cloud_path}")
print("Auto Loader Stream Schema (will be inferred/evolved):")

# Example transformation: count events by type
processed_df = auto_loader_df.groupBy("eventType").count()

# Write results to console with checkpoint location
query = processed_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", checkpoint_path) \
    .start()

query.awaitTermination()
