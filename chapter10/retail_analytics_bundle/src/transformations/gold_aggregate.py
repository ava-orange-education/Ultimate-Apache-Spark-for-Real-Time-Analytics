# ============================================================================
# Gold Aggregation: Business-Level Aggregates and KPIs
# ============================================================================
# Reads from Silver and produces Gold-layer aggregate tables optimized
# for analytics and reporting:
#
#   1. daily_sales_summary     – Revenue, order count, AOV by date & category
#   2. regional_performance    – Revenue and order metrics by region
#   3. product_performance     – Top products by revenue, quantity, avg price
#
# Gold Layer Responsibilities:
#   - Pre-computed aggregates for dashboards
#   - Business KPIs and metrics
#   - Optimized for query performance (fewer rows, wider columns)
# ============================================================================

import argparse
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count, avg, min as spark_min, max as spark_max,
    round as spark_round, to_date, countDistinct, current_timestamp,
    when
)


def parse_args():
    parser = argparse.ArgumentParser(description="Gold aggregation")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    return parser.parse_args()


def build_daily_sales_summary(df: DataFrame) -> DataFrame:
    """Aggregate daily sales by category."""
    completed = df.filter(col("order_status") == "completed")
    return completed \
        .withColumn("order_date", to_date("order_timestamp")) \
        .groupBy("order_date", "category") \
        .agg(
            count("order_id").alias("order_count"),
            countDistinct("customer_id").alias("unique_customers"),
            spark_round(spark_sum("net_amount"), 2).alias("total_revenue"),
            spark_round(avg("net_amount"), 2).alias("avg_order_value"),
            spark_round(spark_sum("discount_amount"), 2).alias("total_discounts"),
            spark_round(avg("discount_pct") * 100, 1).alias("avg_discount_pct"),
        ) \
        .withColumn("_gold_computed_ts", current_timestamp()) \
        .orderBy("order_date", "category")


def build_regional_performance(df: DataFrame) -> DataFrame:
    """Aggregate performance metrics by region."""
    completed = df.filter(col("order_status") == "completed")
    return completed \
        .groupBy("region") \
        .agg(
            count("order_id").alias("total_orders"),
            countDistinct("customer_id").alias("unique_customers"),
            spark_round(spark_sum("net_amount"), 2).alias("total_revenue"),
            spark_round(avg("net_amount"), 2).alias("avg_order_value"),
            spark_round(spark_sum(when(col("is_high_value"), col("net_amount"))
                                   .otherwise(0)), 2).alias("high_value_revenue"),
            spark_round(
                count(when(col("is_high_value"), 1)) / count("*") * 100, 1
            ).alias("high_value_pct"),
        ) \
        .withColumn("_gold_computed_ts", current_timestamp()) \
        .orderBy(col("total_revenue").desc())


def build_product_performance(df: DataFrame) -> DataFrame:
    """Aggregate product-level performance metrics."""
    completed = df.filter(col("order_status") == "completed")
    return completed \
        .groupBy("product_name", "category") \
        .agg(
            count("order_id").alias("times_ordered"),
            spark_round(spark_sum("quantity"), 0).alias("total_units_sold"),
            spark_round(spark_sum("net_amount"), 2).alias("total_revenue"),
            spark_round(avg("unit_price"), 2).alias("avg_unit_price"),
            spark_round(avg("net_amount"), 2).alias("avg_order_value"),
        ) \
        .withColumn("_gold_computed_ts", current_timestamp()) \
        .orderBy(col("total_revenue").desc())


def main():
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    source_table = f"{args.catalog}.{args.schema}.orders_silver"
    print(f"Gold Aggregation: reading from {source_table}")

    silver_df = spark.table(source_table)

    # Build and write each gold table
    gold_tables = {
        "daily_sales_summary": build_daily_sales_summary(silver_df),
        "regional_performance": build_regional_performance(silver_df),
        "product_performance": build_product_performance(silver_df),
    }

    for table_name, gold_df in gold_tables.items():
        full_name = f"{args.catalog}.{args.schema}.{table_name}_gold"
        gold_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(full_name)
        row_count = spark.table(full_name).count()
        print(f"  {full_name}: {row_count} rows")

    # Print summaries
    print("\n=== Daily Sales Summary (latest 5 days) ===")
    spark.table(f"{args.catalog}.{args.schema}.daily_sales_summary_gold") \
        .orderBy(col("order_date").desc()) \
        .show(10, truncate=False)

    print("=== Regional Performance ===")
    spark.table(f"{args.catalog}.{args.schema}.regional_performance_gold").show(truncate=False)

    print("=== Top 10 Products by Revenue ===")
    spark.table(f"{args.catalog}.{args.schema}.product_performance_gold") \
        .orderBy(col("total_revenue").desc()) \
        .show(10, truncate=False)


if __name__ == "__main__":
    main()
