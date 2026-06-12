import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr

# ============================================================
# Step 1: Create a SparkSession
# ============================================================
spark = SparkSession.builder \
    .appName("DroneBatteryMonitor") \
    .getOrCreate()

# ============================================================
# Step 2: Define the input source using readStream
# ============================================================
# Using the rate source for a simple, continuous stream of numbers
source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 10) \
    .load()

# ============================================================
# Step 3: Apply transformations
# ============================================================
# Simulate drone data with battery levels
# Note: rand() generates a new independent random value for each row in each
# micro-batch, making it ideal for simulating per-drone battery readings.
# Each drone_id will receive a different battery_level on every micro-batch,
# mimicking the unpredictable nature of real telemetry data.
drones_df = source_df \
    .selectExpr("value AS drone_id", "(rand() * 100) AS battery_level")

# Filter for low battery alerts
low_battery_alerts_df = drones_df.where("battery_level < 20")

# ============================================================
# Step 4: Define the sink and start the query
# ============================================================

# For cloud storage, use a cloud path:
# checkpoint_path = "/cloud/storage/location/checkpoints/"
# output_path = "/cloud/storage/location/drone_alerts"

# For local/DBFS development:
checkpoint_path = "/tmp/drone_battery_monitor/checkpoints/"
output_path = "/tmp/drone_battery_monitor/drone_alerts"

query = low_battery_alerts_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_path) \
    .start(output_path)  # The .start() method kicks off the query

# ============================================================
# Step 5: In-Flight Monitoring
# ============================================================
# Option 1: Interactive monitoring (suitable for notebooks)
# The while loop polls query progress every 10 seconds.
# Works well in Jupyter or Databricks notebooks where the
# main thread stays alive as long as the notebook is running.
while query.isActive:
    progress = query.lastProgress
    if progress:
        print(f"--- Query Status (ID: {query.id}) ---")
        print(f"Timestamp: {progress['timestamp']}")
        print(f"Input Rows: {progress['numInputRows']}")
        print(f"Processing Rate: {progress['processedRowsPerSecond']} rows/sec")
        print(f"Batch Duration: {progress['durationMs']['triggerExecution']} ms\n")
    time.sleep(10)  # Poll every 10 seconds

# Option 2: Standalone applications (spark-submit)
# In a standalone Python script submitted via spark-submit,
# the main thread exits immediately after .start(), killing
# the stream before it processes any data.
# awaitTermination() blocks the main thread indefinitely,
# keeping the application alive until manually stopped (Ctrl+C)
# or until an error occurs.
# query.awaitTermination()

# ============================================================
# Step 6: Validate the Results (Post-Flight Analysis)
# ============================================================
# Use a standard batch read to inspect the Delta table
alerts = spark.read.format("delta").load(output_path)

print(f"Total critical alerts logged: {alerts.count()}")
alerts.show(5)
