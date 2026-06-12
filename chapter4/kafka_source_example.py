from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize Spark Session
spark = SparkSession.builder.appName("KafkaSourceChapterExample").getOrCreate()

# Create a streaming DataFrame from Kafka
# For a first run, "earliest" reads all existing messages in the topic,
# ensuring you see results immediately. Use "latest" in production to
# process only new messages arriving after the job starts.
kafka_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092,another_host:9092") \
    .option("subscribe", "my_input_topic") \
    .option("startingOffsets", "earliest") \
    .load()

# Print the schema to see the default Kafka fields
print("Kafka Stream DataFrame Schema:")
kafka_stream_df.printSchema()

# Extract and cast key and value to String for common text-based messages
processed_stream_df = kafka_stream_df.selectExpr(
    "CAST(key AS STRING)",
    "CAST(value AS STRING) AS message_payload",
    "topic",
    "partition",
    "offset",
    "timestamp"
)

# Write to console with checkpoint location
# truncate is set to "false" to display the full content of each column.
# Without this, Spark truncates long values (default is 20 characters),
# which can make message payloads appear cut off or unreadable in the output.
query = processed_stream_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/tmp/spark/kafka_source_checkpoint") \
    .start()

query.awaitTermination()
