from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("RddExample").getOrCreate()
sc = spark.sparkContext
# 1. Our raw sales data as a list of tuples.
# (transactionId, customerId, productId, amount)
sales_data_list = [
    (1, 101, 1001, 120.50),
    (2, 102, 1002, 75.00),
    (3, 101, 1003, 250.00),
    (4, 103, 1001, 130.25),
    (5, 102, 1004, 45.99)
]
sales_rdd = sc.parallelize(sales_data_list)

# 2. Transformation: Filter for high-value sales (amount > $100).
# Note we must use positional index `sale[3]`, which is not very readable.
high_value_sales_rdd = sales_rdd.filter(lambda sale: sale[3] > 100.0)

# 3. Transformation: Map to extract the transaction ID and amount.
# Again, we use positional indexes `sale[0]` and `sale[3]`.
customer_transactions_rdd = high_value_sales_rdd.map(lambda sale: (sale[0], sale[3]))

# 4. Action: Collect the results and bring them to the Driver.
results = customer_transactions_rdd.collect()

print("High-Value Sale (TransactionID, Amount):")
for result in results:
    print(result)

spark.stop()
