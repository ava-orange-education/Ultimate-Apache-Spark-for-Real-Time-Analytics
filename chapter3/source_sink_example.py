from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("SourceSinkExample") \
    .getOrCreate()

# 1. Source: Read from the rate source, generating 1 row per second
# The rate source is a built-in testing source that generates rows automatically.
# Schema: timestamp (Timestamp), value (Long)
# - timestamp: When the row was generated
# - value: A monotonically increasing Long starting from 0
rate_source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 1) \
    .load()

# 2. Transformation: A simple operation to square the value
# The value column is a Long type, so we can perform arithmetic operations
transformed_df = rate_source_df.withColumn("squared", col("value") * col("value"))

# 3. Sink: Write the result to the console
# Using a 5-second trigger and append mode
query = transformed_df.writeStream \
    .outputMode("append") \
    .trigger(processingTime='5 seconds') \
    .format("console") \
    .start()

query.awaitTermination()
