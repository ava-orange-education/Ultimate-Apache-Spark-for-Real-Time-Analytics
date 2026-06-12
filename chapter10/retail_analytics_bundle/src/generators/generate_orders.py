# ============================================================================
# Data Generator: Synthetic Retail Orders → JSON Landing Zone
# ============================================================================
# Simulates an upstream transactional system by generating retail order
# data and writing it as JSON files to a Unity Catalog Volume.
#
# This landing zone is then consumed by the bronze_ingest task using
# Auto Loader (cloudFiles), which is the recommended pattern for
# production file-based ingestion on Databricks.
#
# The generator writes multiple batches (files) to simulate incremental
# file arrivals over time, mimicking a real upstream system that drops
# files periodically.
#
# Usage (via DABs):
#   databricks bundle run -t dev generate_sample_data
#
# Usage (direct):
#   python generate_orders.py --catalog main --schema retail_dev \
#       --landing-zone /Volumes/main/retail_dev/data/landing_zone \
#       --num-orders 10000 --num-batches 5
# ============================================================================

import argparse
import random
import uuid
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic retail orders")
    parser.add_argument("--catalog", required=True, help="Unity Catalog name")
    parser.add_argument("--schema", required=True, help="Schema name")
    parser.add_argument("--landing-zone", required=True,
                        help="Volume path for JSON landing zone")
    parser.add_argument("--num-orders", type=int, default=10000,
                        help="Total number of orders to generate")
    parser.add_argument("--num-batches", type=int, default=5,
                        help="Number of JSON file batches to write")
    return parser.parse_args()


SCHEMA = StructType([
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


def generate_order_records(num_orders: int) -> list:
    """Generate realistic retail order records."""
    categories = ["Electronics", "Clothing", "Groceries", "Home & Garden", "Sports"]
    products = {
        "Electronics": [
            ("Laptop", 799.99, 1299.99),
            ("Smartphone", 399.99, 999.99),
            ("Headphones", 29.99, 349.99),
            ("Tablet", 199.99, 799.99),
            ("Smartwatch", 149.99, 499.99),
        ],
        "Clothing": [
            ("T-Shirt", 9.99, 49.99),
            ("Jeans", 29.99, 89.99),
            ("Jacket", 49.99, 199.99),
            ("Sneakers", 39.99, 179.99),
            ("Dress", 24.99, 149.99),
        ],
        "Groceries": [
            ("Organic Milk", 3.99, 7.99),
            ("Bread", 2.49, 5.99),
            ("Coffee Beans", 8.99, 24.99),
            ("Olive Oil", 6.99, 19.99),
            ("Pasta", 1.49, 4.99),
        ],
        "Home & Garden": [
            ("Plant Pot", 9.99, 39.99),
            ("LED Bulb", 4.99, 14.99),
            ("Cushion", 12.99, 49.99),
            ("Garden Hose", 19.99, 59.99),
            ("Tool Set", 29.99, 99.99),
        ],
        "Sports": [
            ("Yoga Mat", 14.99, 49.99),
            ("Dumbbell Set", 24.99, 149.99),
            ("Running Shoes", 49.99, 199.99),
            ("Water Bottle", 9.99, 29.99),
            ("Bicycle Helmet", 19.99, 79.99),
        ],
    }
    regions = ["US-East", "US-West", "US-Central", "EU-West", "EU-East", "APAC"]
    payment_methods = ["credit_card", "debit_card", "paypal", "apple_pay", "bank_transfer"]
    statuses = ["completed", "completed", "completed", "completed",
                "pending", "cancelled", "refunded"]  # Weighted toward completed

    base_time = datetime.now() - timedelta(days=90)
    records = []

    for _ in range(num_orders):
        category = random.choice(categories)
        product_name, min_price, max_price = random.choice(products[category])
        unit_price = round(random.uniform(min_price, max_price), 2)
        quantity = random.randint(1, 5)
        discount_pct = random.choice([0.0, 0.0, 0.0, 0.05, 0.10, 0.15, 0.20])

        # Inject ~2% data quality issues (null values, invalid data)
        has_issue = random.random() < 0.02
        customer_id = None if has_issue else f"CUST-{random.randint(10000, 99999)}"
        region = None if (has_issue and random.random() < 0.5) else random.choice(regions)

        order_time = base_time + timedelta(
            days=random.randint(0, 89),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59),
        )

        records.append((
            str(uuid.uuid4()),
            customer_id,
            product_name,
            category,
            unit_price,
            quantity,
            discount_pct,
            random.choice(payment_methods),
            random.choice(statuses),
            region,
            order_time,
        ))

    return records


def main():
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    landing_zone = args.landing_zone
    orders_per_batch = args.num_orders // args.num_batches

    # Create schema and volume if not exists
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {args.catalog}.{args.schema}.data"
    )

    print(f"Generating {args.num_orders} orders across {args.num_batches} batches")
    print(f"Landing zone: {landing_zone}")

    total_written = 0
    for batch_num in range(args.num_batches):
        records = generate_order_records(orders_per_batch)
        df = spark.createDataFrame(records, schema=SCHEMA)

        # Write each batch as a separate set of JSON files, simulating
        # incremental file drops from an upstream system
        batch_path = f"{landing_zone}/batch_{batch_num:03d}"
        df.write.mode("overwrite").json(batch_path)

        batch_count = df.count()
        total_written += batch_count
        print(f"  Batch {batch_num + 1}/{args.num_batches}: "
              f"{batch_count} records → {batch_path}")

    print(f"\nTotal: {total_written} orders written to {landing_zone}")
    print("These JSON files will be ingested by Auto Loader in bronze_ingest.")

    # Show a sample from the last batch
    sample = spark.read.json(f"{landing_zone}/batch_000")
    print(f"\nSample records from batch_000:")
    sample.show(5, truncate=False)


if __name__ == "__main__":
    main()
