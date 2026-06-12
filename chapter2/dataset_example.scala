import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
val spark = SparkSession.builder.appName("DatasetExample").getOrCreate()
import spark.implicits._ // Crucial for enabling conversions to Datasets

case class Sale(
  transactionId: Long,
  customerId: Int,
  productId: Int,
  amount: Double
)
val salesData = Seq(
  Sale(1L, 101, 1001, 120.50),
  Sale(2L, 102, 1002, 75.00),
  Sale(3L, 101, 1003, 250.00),
  Sale(4L, 103, 1001, 130.25),
  Sale(5L, 102, 1004, 45.99)
)
val salesDS = salesData.toDS()
println("Original Sales Data:")
salesDS.show()
val highValueSalesDS = salesDS.filter(sale => sale.amount > 100.0)
println("High-Value Sales (> $100):")
highValueSalesDS.show()
spark.stop()
