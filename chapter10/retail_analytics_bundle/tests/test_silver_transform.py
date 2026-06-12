# ============================================================================
# Unit Tests: Silver Transformation Logic
# ============================================================================
# Tests the pure transformation functions in isolation using a local
# SparkSession. These tests run in CI without a Databricks cluster.
# ============================================================================

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, BooleanType
)
from datetime import datetime
import sys
import os

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from transformations.silver_transform import (
    cleanse_orders, deduplicate_orders, compute_derived_columns
)


@pytest.fixture(scope="module")
def spark():
    """Create a local SparkSession for testing."""
    session = SparkSession.builder \
        .master("local[1]") \
        .appName("SilverTransformTests") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def sample_bronze_df(spark):
    """Create a sample bronze DataFrame for testing."""
    schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", DoubleType()),
        StructField("quantity", IntegerType()),
        StructField("discount_pct", DoubleType()),
        StructField("payment_method", StringType()),
        StructField("order_status", StringType()),
        StructField("region", StringType()),
        StructField("order_timestamp", TimestampType()),
        StructField("_bronze_ingest_ts", TimestampType()),
        StructField("_source_system", StringType()),
        StructField("_row_hash", StringType()),
    ])

    now = datetime.now()
    data = [
        ("ORD-001", "CUST-001", "Laptop", "Electronics", 999.99, 1, 0.10,
         "credit_card", "completed", "US-East", now, now, "retail_pos", "hash1"),
        ("ORD-002", "CUST-002", "T-Shirt", "Clothing", 29.99, 3, 0.0,
         "paypal", "completed", "EU-West", now, now, "retail_pos", "hash2"),
        ("ORD-003", None, "Coffee", "Groceries", 12.99, 2, 0.05,
         "debit_card", "completed", "US-West", now, now, "retail_pos", "hash3"),
        ("ORD-004", "CUST-004", "Yoga Mat", "Sports", 34.99, 1, 0.0,
         "apple_pay", "pending", None, now, now, "retail_pos", "hash4"),
        ("ORD-005", "CUST-005", "Jeans", "Clothing", -10.0, 1, 0.0,
         "credit_card", "completed", "APAC", now, now, "retail_pos", "hash5"),
    ]

    return spark.createDataFrame(data, schema)


class TestCleanseOrders:
    def test_filters_null_customer_id(self, sample_bronze_df):
        result = cleanse_orders(sample_bronze_df)
        null_customers = result.filter("customer_id IS NULL").count()
        assert null_customers == 0

    def test_filters_null_region(self, sample_bronze_df):
        result = cleanse_orders(sample_bronze_df)
        null_regions = result.filter("region IS NULL").count()
        assert null_regions == 0

    def test_filters_negative_price(self, sample_bronze_df):
        result = cleanse_orders(sample_bronze_df)
        negative_prices = result.filter("unit_price <= 0").count()
        assert negative_prices == 0

    def test_uppercases_category(self, sample_bronze_df):
        result = cleanse_orders(sample_bronze_df)
        categories = [r.category for r in result.select("category").collect()]
        assert all(c == c.upper() for c in categories)

    def test_expected_output_count(self, sample_bronze_df):
        result = cleanse_orders(sample_bronze_df)
        # ORD-003 (null customer), ORD-004 (null region), ORD-005 (negative price) dropped
        assert result.count() == 2


class TestDeduplicateOrders:
    def test_removes_duplicates(self, spark):
        schema = StructType([
            StructField("order_id", StringType()),
            StructField("_bronze_ingest_ts", TimestampType()),
            StructField("value", IntegerType()),
        ])
        data = [
            ("ORD-001", datetime(2024, 1, 1, 10, 0), 100),
            ("ORD-001", datetime(2024, 1, 1, 12, 0), 200),  # Newer
            ("ORD-002", datetime(2024, 1, 1, 10, 0), 300),
        ]
        df = spark.createDataFrame(data, schema)
        result = deduplicate_orders(df)
        assert result.count() == 2
        # Should keep the newer record
        ord1_value = result.filter("order_id = 'ORD-001'").collect()[0]["value"]
        assert ord1_value == 200


class TestComputeDerivedColumns:
    def test_total_amount(self, spark):
        schema = StructType([
            StructField("unit_price", DoubleType()),
            StructField("quantity", IntegerType()),
            StructField("discount_pct", DoubleType()),
        ])
        data = [(100.0, 2, 0.10)]
        df = spark.createDataFrame(data, schema)
        result = compute_derived_columns(df)
        row = result.collect()[0]
        assert row["total_amount"] == 200.0
        assert row["discount_amount"] == 20.0
        assert row["net_amount"] == 180.0

    def test_high_value_flag(self, spark):
        schema = StructType([
            StructField("unit_price", DoubleType()),
            StructField("quantity", IntegerType()),
            StructField("discount_pct", DoubleType()),
        ])
        data = [
            (600.0, 1, 0.0),   # High value (600 > 500)
            (100.0, 2, 0.0),   # Not high value (200 < 500)
        ]
        df = spark.createDataFrame(data, schema)
        result = compute_derived_columns(df)
        rows = result.orderBy("unit_price").collect()
        assert rows[0]["is_high_value"] == False
        assert rows[1]["is_high_value"] == True
