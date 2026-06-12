# ============================================================================
# Silver Transformation: Cleanse, Deduplicate, and Enrich
# ============================================================================
# Reads from Bronze and applies business-level cleansing:
#   - Filter out records with null customer_id or region
#   - Deduplicate by order_id (keep latest by ingestion timestamp)
#   - Compute derived columns (total_amount, net_amount)
#   - Standardize data types and formats
#
# Silver Layer Responsibilities:
#   - Data cleansing and deduplication
#   - Business rule enforcement
#   - Derived column computation
#   - Conformed data types
# ============================================================================

import argparse
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, round as spark_round, upper, trim, when,
    row_number, current_timestamp
)
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="Silver transformation")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    return parser.parse_args()


def cleanse_orders(df: DataFrame) -> DataFrame:
    """Apply data cleansing rules to raw order data."""
    return df \
        .filter(col("customer_id").isNotNull()) \
        .filter(col("region").isNotNull()) \
        .filter(col("unit_price") > 0) \
        .filter(col("quantity") > 0) \
        .withColumn("category", trim(upper(col("category")))) \
        .withColumn("region", trim(upper(col("region")))) \
        .withColumn("payment_method", trim(col("payment_method")))


def deduplicate_orders(df: DataFrame) -> DataFrame:
    """Deduplicate orders by order_id, keeping the latest ingestion."""
    window_spec = Window.partitionBy("order_id").orderBy(col("_bronze_ingest_ts").desc())
    return df \
        .withColumn("_row_num", row_number().over(window_spec)) \
        .filter(col("_row_num") == 1) \
        .drop("_row_num")


def compute_derived_columns(df: DataFrame) -> DataFrame:
    """Compute business-level derived columns."""
    return df \
        .withColumn("total_amount",
                     spark_round(col("unit_price") * col("quantity"), 2)) \
        .withColumn("discount_amount",
                     spark_round(col("unit_price") * col("quantity") * col("discount_pct"), 2)) \
        .withColumn("net_amount",
                     spark_round(
                         col("unit_price") * col("quantity") * (1 - col("discount_pct")), 2
                     )) \
        .withColumn("is_high_value",
                     when(col("unit_price") * col("quantity") > 500, True).otherwise(False))


def main():
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    source_table = f"{args.catalog}.{args.schema}.orders_bronze"
    target_table = f"{args.catalog}.{args.schema}.orders_silver"

    print(f"Silver Transformation: {source_table} → {target_table}")

    # Read bronze validated data
    bronze_df = spark.table(source_table)
    initial_count = bronze_df.count()

    # Apply transformation pipeline
    silver_df = bronze_df \
        .transform(cleanse_orders) \
        .transform(deduplicate_orders) \
        .transform(compute_derived_columns) \
        .withColumn("_silver_processed_ts", current_timestamp()) \
        .select(
            "order_id", "customer_id", "product_name", "category",
            "unit_price", "quantity", "discount_pct", "total_amount",
            "discount_amount", "net_amount", "is_high_value",
            "payment_method", "order_status", "region",
            "order_timestamp", "_silver_processed_ts", "_row_hash"
        )

    final_count = silver_df.count()
    dropped = initial_count - final_count

    # Write silver table
    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)

    print(f"Silver transformation complete:")
    print(f"  Input records:   {initial_count}")
    print(f"  Output records:  {final_count}")
    print(f"  Dropped/deduped: {dropped}")
    print(f"\nSample silver records:")
    spark.table(target_table).select(
        "order_id", "customer_id", "category", "net_amount",
        "is_high_value", "region", "order_status"
    ).show(5, truncate=False)


if __name__ == "__main__":
    main()
