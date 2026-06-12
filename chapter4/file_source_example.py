from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("TraditionalFileSource").getOrCreate()

# Define the schema for incoming JSON data
sensor_data_schema = StructType([
    StructField("sensorId", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

# Specify paths
input_path = "/tmp/streaming_files/sensor_readings"
checkpoint_path = "/tmp/streaming_files/checkpoints/sensor_alerts"

# Create a streaming DataFrame from the file source
file_stream_df = spark.readStream \
    .format("json") \
    .schema(sensor_data_schema) \
    .option("maxFilesPerTrigger", 1) \
    .load(input_path)

print(f"Monitoring directory: {input_path} for new JSON files.")
file_stream_df.printSchema()

# Apply transformation
high_temp_alerts_df = file_stream_df.filter(col("temperature") > 28.0)

# Write alerts to console
query = high_temp_alerts_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", checkpoint_path) \
    .start()

query.awaitTermination()
