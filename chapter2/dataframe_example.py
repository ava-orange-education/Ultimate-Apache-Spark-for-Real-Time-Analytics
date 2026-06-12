from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType

spark = SparkSession.builder.appName("DataFrameExample").getOrCreate()

# Our raw sales data
sales_data = [
    (1, 101, 1001, 120.50),
    (2, 102, 1002, 75.00),
    (3, 101, 1003, 250.00),
    (4, 103, 1001, 130.25),
    (5, 102, 1004, 45.99)
]

# 1. Define the explicit schema with correct data types.
# This makes the code self-documenting and prevents inference errors.
schema = StructType([
    StructField("transactionId", LongType(), False),
    StructField("customerId", IntegerType(), False),
    StructField("productId", IntegerType(), False),
    StructField("amount", DoubleType(), False)
])
# The 'False' argument means the column cannot contain null values.

# Create the DataFrame using the data and the explicit schema.
sales_df = spark.createDataFrame(sales_data, schema)

# 2. Transformation: Filter for high-value sales.
high_value_sales_df = sales_df.where(col("amount") > 100.0)

# 3. Transformation: Select the desired columns.
customer_transactions_df = high_value_sales_df.select(col("transactionId"), col("amount"))

# 4. Action: Show the results in a nicely formatted table.
print("High-Value Sale (TransactionID, Amount):")
customer_transactions_df.show()

spark.stop()
