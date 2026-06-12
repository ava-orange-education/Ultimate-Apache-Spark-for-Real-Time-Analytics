from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType, DoubleType

spark = SparkSession.builder.appName("LazyEvaluationExample").getOrCreate()

# Expanding our previous sales data example to include product categories
# This builds on the data we used in the RDD and DataFrame examples

sales_data = [
    (1, 101, 1001, "Electronics", 120.50),
    (2, 102, 1002, "Clothing", 75.00),
    (3, 101, 1003, "Electronics", 250.00),
    (4, 103, 1001, "Electronics", 130.25),
    (5, 102, 1004, "Home", 45.99),
    (6, 101, 1005, "Electronics", 1250.00),
    (7, 104, 1006, "Electronics", 1575.99),
    (8, 103, 1007, "Clothing", 95.00),
    (9, 104, 1008, "Electronics", 2100.00),
    (10, 102, 1009, "Electronics", 1100.50)
]

# Define the schema (adding product_category to our previous schema)
schema = StructType([
    StructField("transactionId", LongType(), False),
    StructField("customerId", IntegerType(), False),
    StructField("productId", IntegerType(), False),
    StructField("product_category", StringType(), False),
    StructField("amount", DoubleType(), False)
])

# Create the DataFrame using the data and explicit schema
sales_df = spark.createDataFrame(sales_data, schema)

# 1. Transformation: Filter for sales from a specific product category
electronics_sales = sales_df.where(col("product_category") == "Electronics")
# ---> NOTHING HAS HAPPENED ON THE CLUSTER YET. A node was added to the DAG.

# 2. Transformation: Filter for high-value sales
high_value_electronics = electronics_sales.where(col("amount") > 1000.0)
# ---> STILL NOTHING. The DAG is now longer.

# 3. Transformation: Group by customer and count their high-value purchases
customer_counts = high_value_electronics.groupBy("customerId").count()
# ---> STILL NOTHING. A wide transformation (shuffle) has been added to the plan.

# 4. Action: Show the customers with their purchase counts
customer_counts.orderBy(desc("count")).show()
# ---> EXECUTION STARTS NOW!
# Spark analyzes the complete DAG, optimizes the plan, and executes all transformations.

spark.stop()
