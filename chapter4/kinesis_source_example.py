from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize Spark Session
# Ensure the Kinesis connector JAR is included via --packages or spark.jars.packages
spark = SparkSession.builder \
    .appName("KinesisSourceChapterExample") \
    .getOrCreate()

# Define Kinesis stream name and AWS region
kinesis_stream_name = "my-kinesis-data-stream"
aws_region = "us-east-1"

# Create a streaming DataFrame from Kinesis
# Note: "LATEST" reads only new records arriving after the job starts.
# For a first run with existing data in the stream, use "TRIM_HORIZON"
# to read from the beginning of the stream (equivalent to "earliest" in Kafka)
kinesis_stream_df = spark.readStream \
    .format("kinesis") \
    .option("streamName", kinesis_stream_name) \
    .option("region", aws_region) \
    .option("initialPositionInStream", "TRIM_HORIZON") \
    .load()
    # For LocalStack local testing, uncomment the line below:
    # .option("kinesis.endpointUrl", "http://localhost:4566") \

# Print the schema to inspect Kinesis default fields
print("Kinesis Stream DataFrame Schema:")
kinesis_stream_df.printSchema()
# Expected schema:
# root
#  |-- data: binary (the message payload as a byte array)
#  |-- streamName: string
#  |-- partitionKey: string
#  |-- sequenceNumber: string
#  |-- approximateArrivalTimestamp: timestamp

# Extract and cast the binary 'data' column to string
# Assumes the producer serialized the payload as UTF-8 encoded text or JSON
processed_stream_df = kinesis_stream_df.selectExpr(
    "CAST(data AS STRING) AS message_payload",
    "partitionKey",
    "sequenceNumber",
    "approximateArrivalTimestamp"
)

# Write to console for development and verification
# truncate=false ensures full message payloads are visible
# (default truncates values at 20 characters)
query = processed_stream_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/tmp/spark/kinesis_source_checkpoint") \
    .start()

query.awaitTermination()
