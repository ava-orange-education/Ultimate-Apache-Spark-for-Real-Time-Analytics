# ============================================================================
# Python-Native Model Inference with Pandas UDFs and Broadcast
# ============================================================================
# This example demonstrates how to integrate a Python-native model (XGBoost)
# into a Spark Structured Streaming pipeline using:
#
#   1. Broadcast variables – send the model to executors ONCE
#   2. Pandas UDFs         – vectorized inference using Apache Arrow
#
# This pattern is essential when models are trained outside Spark MLlib
# (e.g., scikit-learn, XGBoost, PyTorch, TensorFlow). The Pandas UDF
# leverages Arrow for batched data transfer between JVM and Python,
# amortizing the serialization cost over many rows.
#
# The example also shows how to tune spark.sql.execution.arrow.maxRecordsPerBatch
# to balance latency and throughput.
#
# NOTE: On Databricks shared clusters, spark.sparkContext.broadcast() is
# not available. Use pickle serialization with closure capture instead.
# This example shows the broadcast approach (single-user clusters).
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - XGBoost
#   - scikit-learn (for generating synthetic training data)
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, pandas_udf, struct, rand, round as spark_round,
    when, lit, array
)
from pyspark.sql.types import DoubleType, ArrayType
import pandas as pd
import xgboost as xgb
import numpy as np
import tempfile
import os

spark = SparkSession.builder \
    .appName("XGBoostPandasUDFInference") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Step 1: Train an XGBoost model locally (simulating offline training)
# ============================================================================
print("=" * 60)
print("Step 1: Training XGBoost model on synthetic data")
print("=" * 60)

from sklearn.datasets import make_classification

# Generate synthetic binary classification data
X_train, y_train = make_classification(
    n_samples=1000, n_features=3, n_informative=3,
    n_redundant=0, random_state=42
)

# Train XGBoost model
dtrain = xgb.DMatrix(X_train, label=y_train, feature_names=["f1", "f2", "f3"])
params = {
    "max_depth": 4,
    "eta": 0.1,
    "objective": "binary:logistic",
    "eval_metric": "logloss",
    "seed": 42
}
xgb_model = xgb.train(params, dtrain, num_boost_round=50)

# Save model to disk
model_path = os.path.join(tempfile.mkdtemp(), "xgboost_model.json")
xgb_model.save_model(model_path)
print(f"XGBoost model saved to: {model_path}")

# Verify model works
test_pred = xgb_model.predict(xgb.DMatrix(X_train[:5], feature_names=["f1", "f2", "f3"]))
print(f"Sample predictions: {test_pred}")

# ============================================================================
# Step 2: Load and broadcast the model
# ============================================================================
print("\n" + "=" * 60)
print("Step 2: Broadcasting model to executors")
print("=" * 60)

# Load the model on the driver
local_model = xgb.Booster()
local_model.load_model(model_path)

# Broadcast the model to all executors (sent once, cached locally)
broadcast_model = spark.sparkContext.broadcast(local_model)
print("Model broadcast to executors successfully.")

# ============================================================================
# Step 3: Configure Arrow batch size for latency tuning
# ============================================================================
# Smaller batch sizes reduce per-record latency but increase overhead.
# Larger batches improve throughput via vectorization.
# Default is 10,000. For low-latency streaming, values like 500-2000 are common.
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "500")
print("Arrow maxRecordsPerBatch set to 500 for lower latency.")

# ============================================================================
# Step 4: Define the Pandas UDF for vectorized inference
# ============================================================================
@pandas_udf(DoubleType())
def predict_xgboost(f1: pd.Series, f2: pd.Series, f3: pd.Series) -> pd.Series:
    """Vectorized UDF that runs XGBoost inference on batches of rows."""
    model = broadcast_model.value
    # Combine feature columns into a DataFrame
    X = pd.DataFrame({"f1": f1, "f2": f2, "f3": f3})
    dmatrix = xgb.DMatrix(X, feature_names=["f1", "f2", "f3"])
    # Perform bulk prediction (returns probabilities for binary classification)
    predictions = model.predict(dmatrix)
    return pd.Series(predictions)

# ============================================================================
# Step 5: Test with batch data first
# ============================================================================
print("\n" + "=" * 60)
print("Step 3: Testing inference on batch data")
print("=" * 60)

# Create a Spark DataFrame from some of the training data
batch_test = spark.createDataFrame(
    [(float(row[0]), float(row[1]), float(row[2])) for row in X_train[:10]],
    ["f1", "f2", "f3"]
)

batch_predictions = batch_test.withColumn(
    "fraud_score", predict_xgboost(col("f1"), col("f2"), col("f3"))
)
print("Batch inference results:")
batch_predictions.show(truncate=False)

# ============================================================================
# Step 6: Apply to a simulated stream
# ============================================================================
print("=" * 60)
print("Step 4: Streaming inference with Pandas UDF")
print("=" * 60)

# Generate a streaming DataFrame using rate source
stream_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 5) \
    .load()

# Simulate three numerical features from the rate source
feature_stream = stream_df.select(
    col("timestamp"),
    col("value").alias("event_id"),
    # Generate synthetic features using deterministic transforms of value
    spark_round((col("value") % 100).cast("double") / 50.0 - 1.0, 4).alias("f1"),
    spark_round((col("value") % 73).cast("double") / 36.5 - 1.0, 4).alias("f2"),
    spark_round((col("value") % 41).cast("double") / 20.5 - 1.0, 4).alias("f3"),
)

# Apply the Pandas UDF to the stream
predictions_stream = feature_stream.withColumn(
    "fraud_score", predict_xgboost(col("f1"), col("f2"), col("f3"))
)

# Write results to console
query = predictions_stream \
    .writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("numRows", 10) \
    .trigger(processingTime="5 seconds") \
    .start()

print("Streaming inference with XGBoost Pandas UDF started.")
print("Press Ctrl+C to stop.\n")

try:
    query.awaitTermination(timeout=30)
except KeyboardInterrupt:
    pass
finally:
    query.stop()
    print("\nStreaming query stopped.")

spark.stop()
