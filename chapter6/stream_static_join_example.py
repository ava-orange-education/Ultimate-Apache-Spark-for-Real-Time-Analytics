# ============================================================================
# Stream–Static Join: Enriching a Live Order Stream with a Product Catalog
# ============================================================================
# A stream–static join looks up reference data (a "dimension table") for
# every row arriving on the stream. This is the streaming equivalent of a
# batch JOIN between a fact table and a dimension table.
#
# Key characteristics:
#   - The static side is read ONCE at query start and cached in memory.
#   - Every micro-batch on the stream side is joined against the full
#     static DataFrame — no watermark or time constraint is needed.
#   - Supports inner and left outer joins (stream on the left).
#   - If the static data changes infrequently (e.g., product catalog),
#     restart the query to pick up updates. For frequently changing
#     dimensions, consider a stream–stream join instead.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)
import os, shutil, json

spark = SparkSession.builder.appName("StreamStaticJoinExample").getOrCreate()

# ============================================================================
# 1. Create the STATIC side: a product catalog (dimension table)
# ============================================================================
products = [
    ("P001", "Laptop",      "Electronics", 999.99),
    ("P002", "Headphones",  "Electronics", 149.99),
    ("P003", "Coffee Maker", "Kitchen",    79.99),
    ("P004", "Running Shoes", "Sports",   129.99),
    ("P005", "Desk Lamp",   "Office",      45.99),
]

product_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DoubleType(), True),
])

# This is a regular (non-streaming) DataFrame — read once, cached in memory
products_df = spark.createDataFrame(products, schema=product_schema)
print("Static Product Catalog:")
products_df.show(truncate=False)

# ============================================================================
# 2. Create the STREAMING side: incoming order events
# ============================================================================
order_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("quantity", IntegerType(), True),
    StructField("order_time", TimestampType(), True),
])

input_dir = "/tmp/stream_static_join/orders"
checkpoint_dir = "/tmp/stream_static_join/checkpoints"

# Cleanup for repeatable runs
for d in (input_dir, checkpoint_dir):
    if os.path.exists(d):
        shutil.rmtree(d)
os.makedirs(input_dir, exist_ok=True)

# Sample order events — note P006 does NOT exist in the product catalog
orders_batch1 = [
    {"order_id": "ORD-1001", "product_id": "P001", "quantity": 1, "order_time": "2024-03-15T09:00:00"},
    {"order_id": "ORD-1002", "product_id": "P003", "quantity": 2, "order_time": "2024-03-15T09:05:00"},
    {"order_id": "ORD-1003", "product_id": "P002", "quantity": 1, "order_time": "2024-03-15T09:10:00"},
    {"order_id": "ORD-1004", "product_id": "P006", "quantity": 3, "order_time": "2024-03-15T09:15:00"},
    {"order_id": "ORD-1005", "product_id": "P004", "quantity": 2, "order_time": "2024-03-15T09:20:00"},
]

with open(os.path.join(input_dir, "batch1.json"), "w") as f:
    for o in orders_batch1:
        f.write(json.dumps(o) + "\n")

# ============================================================================
# 3. Build the streaming pipeline with a JOIN
# ============================================================================
orders_stream_df = spark.readStream.schema(order_schema).json(input_dir)

# INNER JOIN: Only orders with a matching product_id appear in the output.
# Order ORD-1004 (product_id=P006) will be dropped because P006 is not in
# the catalog. Use a LEFT OUTER join (see below) to keep unmatched orders.
enriched_df = orders_stream_df.join(
    products_df,
    on="product_id",
    how="inner"
)

# Calculate the total price for each order line
enriched_with_total = enriched_df.withColumn(
    "total_price", col("quantity") * col("unit_price")
).select(
    "order_id", "order_time", "product_name", "category",
    "quantity", "unit_price", "total_price"
)

# ============================================================================
# LEFT OUTER JOIN alternative (uncomment to use):
# Keeps ALL streaming rows, fills NULLs for unmatched products.
# This lets you detect orders referencing unknown product IDs.
#
# enriched_df = orders_stream_df.join(
#     products_df,
#     on="product_id",
#     how="left"
# )
# ============================================================================

# Write enriched stream to console
query = (enriched_with_total.writeStream
         .outputMode("append")
         .format("console")
         .option("truncate", False)
         .option("checkpointLocation", checkpoint_dir)
         .start()
)

print("Stream-static join query started. Drop order JSON files into:", input_dir)
query.awaitTermination()
