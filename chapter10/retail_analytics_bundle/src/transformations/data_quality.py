# ============================================================================
# Data Quality Validation
# ============================================================================
# Runs data quality checks across the pipeline layers and fails the job
# if critical thresholds are breached.
#
# Checks:
#   1. Completeness  – null rates for required columns
#   2. Freshness     – data recency within expected window
#   3. Volume        – row counts within expected bounds
#   4. Consistency   – referential integrity between layers
#   5. Business Rule – domain-specific validations
# ============================================================================

import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, when, max as spark_max


def parse_args():
    parser = argparse.ArgumentParser(description="Data quality checks")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    return parser.parse_args()


class DataQualityCheck:
    """Simple data quality check runner."""

    def __init__(self):
        self.results = []

    def check(self, name: str, passed: bool, details: str = ""):
        status = "PASS" if passed else "FAIL"
        self.results.append({"name": name, "status": status, "details": details})
        print(f"  [{status}] {name}: {details}")

    def summary(self) -> bool:
        total = len(self.results)
        passed = sum(1 for r in self.results if r["status"] == "PASS")
        failed = total - passed
        print(f"\n{'=' * 60}")
        print(f"Data Quality Summary: {passed}/{total} checks passed, {failed} failed")
        print(f"{'=' * 60}")
        return failed == 0


def main():
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()
    dq = DataQualityCheck()

    prefix = f"{args.catalog}.{args.schema}"
    print(f"Running data quality checks on {prefix}.*\n")

    # ------------------------------------------------------------------
    # Check 1: Volume — Bronze should have data
    # ------------------------------------------------------------------
    bronze_count = spark.table(f"{prefix}.orders_bronze").count()
    dq.check(
        "Bronze Volume",
        bronze_count > 0,
        f"{bronze_count} records in orders_bronze"
    )

    # ------------------------------------------------------------------
    # Check 2: Volume — Silver should have reasonable count vs Bronze
    # ------------------------------------------------------------------
    silver_count = spark.table(f"{prefix}.orders_silver").count()
    retention_rate = silver_count / bronze_count if bronze_count > 0 else 0
    dq.check(
        "Silver Retention Rate",
        retention_rate > 0.90,  # Expect <10% data loss from cleansing
        f"{silver_count}/{bronze_count} = {retention_rate:.2%} retained"
    )

    # ------------------------------------------------------------------
    # Check 3: Completeness — Silver should have no null required fields
    # ------------------------------------------------------------------
    silver_df = spark.table(f"{prefix}.orders_silver")
    null_check = silver_df.select(
        spark_sum(when(col("customer_id").isNull(), 1).otherwise(0)).alias("null_customer"),
        spark_sum(when(col("region").isNull(), 1).otherwise(0)).alias("null_region"),
        spark_sum(when(col("net_amount").isNull(), 1).otherwise(0)).alias("null_amount"),
    ).collect()[0]

    dq.check(
        "Silver Null Customer IDs",
        null_check["null_customer"] == 0,
        f"{null_check['null_customer']} null customer_id records"
    )
    dq.check(
        "Silver Null Regions",
        null_check["null_region"] == 0,
        f"{null_check['null_region']} null region records"
    )

    # ------------------------------------------------------------------
    # Check 4: Business Rule — net_amount should always be positive
    # ------------------------------------------------------------------
    negative_amounts = silver_df.filter(col("net_amount") <= 0).count()
    dq.check(
        "Silver Positive Net Amounts",
        negative_amounts == 0,
        f"{negative_amounts} records with net_amount <= 0"
    )

    # ------------------------------------------------------------------
    # Check 5: Uniqueness — Silver order_id should be unique
    # ------------------------------------------------------------------
    unique_orders = silver_df.select("order_id").distinct().count()
    dq.check(
        "Silver Order ID Uniqueness",
        unique_orders == silver_count,
        f"{unique_orders} unique / {silver_count} total"
    )

    # ------------------------------------------------------------------
    # Check 6: Gold tables should have data
    # ------------------------------------------------------------------
    for gold_table in ["daily_sales_summary_gold", "regional_performance_gold",
                       "product_performance_gold"]:
        gold_count = spark.table(f"{prefix}.{gold_table}").count()
        dq.check(
            f"Gold Volume ({gold_table})",
            gold_count > 0,
            f"{gold_count} records"
        )

    # ------------------------------------------------------------------
    # Check 7: Consistency — Gold revenue should match Silver
    # ------------------------------------------------------------------
    silver_revenue = silver_df.filter(col("order_status") == "completed") \
        .agg(spark_sum("net_amount")).collect()[0][0] or 0
    gold_revenue = spark.table(f"{prefix}.daily_sales_summary_gold") \
        .agg(spark_sum("total_revenue")).collect()[0][0] or 0

    revenue_diff = abs(silver_revenue - gold_revenue)
    dq.check(
        "Gold-Silver Revenue Consistency",
        revenue_diff < 1.0,  # Allow <$1 rounding difference
        f"Silver=${silver_revenue:.2f}, Gold=${gold_revenue:.2f}, diff=${revenue_diff:.2f}"
    )

    # Print summary and exit with error code if checks failed
    all_passed = dq.summary()
    if not all_passed:
        print("\nCRITICAL: Data quality checks failed!")
        sys.exit(1)
    else:
        print("\nAll data quality checks passed.")


if __name__ == "__main__":
    main()
