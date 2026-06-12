from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# ============================================================
# Step 1: Initialize the SparkSession
# ============================================================

# Option 1: Databricks or managed platforms (recommended for production)
# Credentials are pre-configured by the platform.
spark = SparkSession.builder \
    .appName("DroneFleetMonitor") \
    .getOrCreate()

# Option 2: AWS S3 with explicit credentials (development only)
# Never hardcode credentials in production code
# spark = SparkSession.builder \
#     .appName("DroneFleetMonitor") \
#     .config("spark.hadoop.fs.s3a.access.key", "YOUR_AWS_ACCESS_KEY") \
#     .config("spark.hadoop.fs.s3a.secret.key", "YOUR_AWS_SECRET_KEY") \
#     .config("spark.hadoop.fs.s3a.impl",
#             "org.apache.hadoop.fs.s3a.S3AFileSystem") \
#     .getOrCreate()

# ============================================================
# Step 2: Define the Schema and Read the Stream
# ============================================================

# Define the schema for our incoming drone telemetry data
# Explicit schema prevents costly inference and catches data quality issues early
drone_schema = StructType([
    StructField("drone_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("battery_level", DoubleType(), True),
    StructField("status", StringType(), True)
])

# Production path (requires S3 credentials configured above)
# source_path = "s3a://drone-telemetry-bucket/reports/"

# Local development path (no credentials required, for readers following along)
# Point this to the sample_data/ directory included with this chapter's code
# to run the pipeline locally with pre-built test data:
# source_path = "sample_data/"
source_path = "/tmp/drone-telemetry/"

# Create the streaming DataFrame by reading from the source path
drone_stream_df = spark.readStream \
    .schema(drone_schema) \
    .json(source_path)

# ============================================================
# Step 3: Apply Transformations for Real-Time Insights
# ============================================================

# Filter for drones that are "In-Flight" with battery below 20%
low_battery_alerts_df = drone_stream_df.filter(
    (drone_stream_df.status == "In-Flight") &
    (drone_stream_df.battery_level < 0.20)
)

# ============================================================
# Step 4: Start the Stream and Append to a Delta Table
# ============================================================

# Write the alerts to a Delta table in append mode
# Production path:
# checkpoint_path = "s3a://drone-telemetry-bucket/checkpoints/alerts/"
# output_path = "s3a://drone-telemetry-bucket/delta/alerts"

# Local development path:
checkpoint_path = "/tmp/drone-telemetry/checkpoints/alerts/"
output_path = "/tmp/drone-telemetry/delta/alerts"

query = low_battery_alerts_df.writeStream \
    .outputMode("append") \
    .format("delta") \
    .trigger(processingTime='30 seconds') \
    .option("checkpointLocation", checkpoint_path) \
    .start(output_path)

query.awaitTermination()
