# ============================================================================
# Real-Time Fraud Detection with Streaming Inference
# ============================================================================
# This example demonstrates a complete real-time classification pipeline:
#
#   1. Train a RandomForest fraud classifier on historical batch data
#   2. Read a simulated transaction stream (using rate source + synthetic data)
#   3. Apply the trained PipelineModel to classify each transaction
#   4. Extract fraud probability using vector_to_array (JVM-optimized)
#   5. Filter high-confidence fraud alerts and write to console
#
# In production, the stream source would be Kafka and the sink would write
# fraud alerts to a Kafka topic or Delta table. This example uses the rate
# source and console sink for local testing.
#
# KEY CONCEPT: The model is loaded ONCE on the driver before the streaming
# query starts. It is NOT loaded inside foreachBatch or per-micro-batch.
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - This example runs locally with synthetic data for demonstration
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, rand, round as spark_round, lit, array
)
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.functions import vector_to_array
import tempfile
import os

spark = SparkSession.builder \
    .appName("FraudDetectionStreaming") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Step 1: Train the fraud detection model offline (batch)
# ============================================================================
print("=" * 60)
print("Step 1: Training fraud detection model on historical data")
print("=" * 60)

training_data = spark.createDataFrame([
    ("electronics", 1500.0, 1.0),
    ("grocery",       45.0, 0.0),
    ("electronics", 2200.0, 1.0),
    ("grocery",       32.0, 0.0),
    ("travel",       800.0, 0.0),
    ("electronics", 3500.0, 1.0),
    ("grocery",       28.0, 0.0),
    ("travel",      5000.0, 1.0),
    ("electronics",   50.0, 0.0),
    ("travel",       150.0, 0.0),
    ("grocery",       60.0, 0.0),
    ("electronics", 4200.0, 1.0),
    ("travel",      4500.0, 1.0),
    ("grocery",       15.0, 0.0),
    ("travel",       200.0, 0.0),
    ("electronics", 1800.0, 1.0),
    ("grocery",       22.0, 0.0),
    ("electronics", 2800.0, 1.0),
    ("travel",      3200.0, 1.0),
    ("grocery",       55.0, 0.0),
], ["category", "amount", "label"])

# Build and fit the pipeline
indexer = StringIndexer(inputCol="category", outputCol="cat_idx")
indexer.setHandleInvalid("keep")
assembler = VectorAssembler(inputCols=["cat_idx", "amount"], outputCol="features")
rf = RandomForestClassifier(
    labelCol="label", featuresCol="features",
    numTrees=20, maxDepth=5, seed=42
)
pipeline = Pipeline(stages=[indexer, assembler, rf])
fraud_model = pipeline.fit(training_data)

# Save and reload model (simulating loading from MLflow Model Registry)
model_path = os.path.join(tempfile.mkdtemp(), "fraud_model")
fraud_model.save(model_path)
fraud_model = PipelineModel.load(model_path)
print("Model trained and saved successfully.\n")

# ============================================================================
# Step 2: Create a simulated transaction stream
# ============================================================================
# Using the rate source to generate synthetic streaming data.
# In production, this would be: spark.readStream.format("kafka")...
print("=" * 60)
print("Step 2: Starting streaming inference")
print("=" * 60)

categories = ["electronics", "grocery", "travel"]

# Generate a streaming DataFrame using the rate source
stream_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 5) \
    .load()

# Simulate transaction data by deriving category and amount from rate values
transactions_stream = stream_df.select(
    col("timestamp"),
    col("value").alias("transaction_id"),
    # Cycle through categories
    when(col("value") % 3 == 0, lit("electronics"))
    .when(col("value") % 3 == 1, lit("grocery"))
    .otherwise(lit("travel")).alias("category"),
    # Random amount: some high (potentially fraudulent), some low
    spark_round(
        when(col("value") % 5 == 0, rand() * 5000 + 1000)
        .otherwise(rand() * 100 + 10),
        2
    ).alias("amount")
)

# ============================================================================
# Step 3: Apply the trained model to the stream
# ============================================================================
# The transform() method applies all feature engineering steps and the
# classifier in a single call.
predictions = fraud_model.transform(transactions_stream)

# ============================================================================
# Step 4: Extract fraud probability and filter alerts
# ============================================================================
# vector_to_array converts the Spark ML DenseVector to a native array,
# keeping execution entirely within the JVM (no Python serialization).
processed_stream = predictions.select(
    col("timestamp"),
    col("transaction_id"),
    col("category"),
    col("amount"),
    col("prediction"),
    vector_to_array(col("probability"))[1].alias("fraud_score")
)

# Filter high-confidence fraud events
alerts = processed_stream.filter("fraud_score > 0.5")

# ============================================================================
# Step 5: Write fraud alerts to console sink
# ============================================================================
# In production, write to Kafka:
#   .format("kafka")
#   .option("kafka.bootstrap.servers", "host:port")
#   .option("topic", "fraud_alerts")
query = alerts \
    .writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("numRows", 20) \
    .trigger(processingTime="5 seconds") \
    .start()

print("Streaming query started. Watching for fraud alerts...")
print("Press Ctrl+C to stop.\n")

try:
    query.awaitTermination(timeout=30)
except KeyboardInterrupt:
    pass
finally:
    query.stop()
    print("\nStreaming query stopped.")

spark.stop()
