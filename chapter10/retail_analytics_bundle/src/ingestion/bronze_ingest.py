# ============================================================================
# Bronze Ingestion: Auto Loader from JSON Landing Zone
# ============================================================================
# Uses Databricks Auto Loader (cloudFiles) to incrementally ingest raw
# JSON files from a Volume-based landing zone into a Bronze Delta table.
#
# Auto Loader advantages:
#   - Automatically discovers new files as they arrive
#   - Tracks which files have been processed (via checkpoint)
#   - Supports schema inference and evolution
#   - Scales to millions of files without listing overhead
#
# In this example, we use trigger(availableNow=True) to process all
# pending files and then stop — suitable for scheduled batch jobs.
# For continuous ingestion, replace with trigger(processingTime="1 minute")
# or use continuous mode.
#
# Bronze Layer Responsibilities:
#   - Ingest raw data as-is (no business logic)
#   - Add ingestion metadata (_ingest_timestamp, _source_file)
#   - Enforce schema at read time
#   - Track processed files via checkpoint
# ============================================================================

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, input_file_name, md5, concat_ws
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)


def parse_args():
    parser = argparse.ArgumentParser(description="Bronze ingestion via Auto Loader")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--landing-zone", required=True,
                        help="Volume path containing raw JSON files")
    parser.add_argument("--checkpoint-path", required=True,
                        help="Checkpoint path for Auto Loader state")
    return parser.parse_args()


# Explicit schema for the raw JSON files.
# Defining the schema upfront avoids schema inference overhead and
# ensures consistency across runs.
RAW_ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("unit_price", DoubleType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("discount_pct", DoubleType(), False),
    StructField("payment_method", StringType(), False),
    StructField("order_status", StringType(), False),
    StructField("region", StringType(), True),
    StructField("order_timestamp", TimestampType(), False),
])


def main():
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    landing_zone = args.landing_zone
    checkpoint_path = args.checkpoint_path
    target_table = f"{args.catalog}.{args.schema}.orders_bronze"

    print(f"Bronze Ingestion (Auto Loader)")
    print(f"  Source:     {landing_zone}")
    print(f"  Target:     {target_table}")
    print(f"  Checkpoint: {checkpoint_path}")

    # Create schema if not exists
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")

    # Read from landing zone using Auto Loader (cloudFiles)
    raw_stream = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .schema(RAW_ORDER_SCHEMA)
        .load(landing_zone)
    )

    # Add ingestion metadata columns
    bronze_stream = (
        raw_stream
        .withColumn("_bronze_ingest_ts", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_source_system", lit("retail_pos"))
        .withColumn("_row_hash", md5(concat_ws("||",
            "order_id", "customer_id", "product_name",
            "unit_price", "quantity",
        )))
    )

    # Write to Bronze Delta table using trigger(availableNow=True)
    # This processes all pending files and then stops — ideal for
    # scheduled batch jobs orchestrated by DABs.
    query = (
        bronze_stream
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    # Wait for the streaming query to complete
    query.awaitTermination()

    # Report results
    count = spark.table(target_table).count()
    print(f"\nBronze ingestion complete: {count} total records in {target_table}")
    print("Sample records:")
    spark.table(target_table).select(
        "order_id", "customer_id", "category", "unit_price",
        "region", "_source_file", "_bronze_ingest_ts"
    ).show(5, truncate=False)


if __name__ == "__main__":
    main()
