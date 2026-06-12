from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

spark = SparkSession.builder.appName("WatermarkExample").getOrCreate()

# Define the schema for our streaming sales data
# This extends our earlier sales examples with an event_time timestamp column
sales_schema = StructType([
    StructField("event_time", TimestampType(), False),
    StructField("product_category", StringType(), False),
    StructField("amount", DoubleType(), False)
])

# Create a streaming DataFrame by reading JSON files from a directory
# In production, this could be a Kafka source or cloud event hub
streaming_sales_df = spark.readStream \
    .schema(sales_schema) \
    .json("/tmp/streaming_sales_input")

# Without watermark (DANGEROUS - state grows unbounded):
# aggregated_sales = streaming_sales_df \
#     .groupBy(
#         window(col("event_time"), "5 minutes"),
#         col("product_category")
#     ) \
#     .sum("amount")

# With watermark (SAFE - state is bounded):
# Define a watermark of 10 minutes on the "event_time" column
aggregated_sales = streaming_sales_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),  # 5-minute tumbling window
        col("product_category")                   # Same column we used in earlier examples
    ) \
    .sum("amount")  # Total sales per window per category

# This computes: "What were the total sales for each product category
# in every 5-minute window, keeping state for up to 10 minutes?"

# Write the aggregated results to the console
query = aggregated_sales.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()
