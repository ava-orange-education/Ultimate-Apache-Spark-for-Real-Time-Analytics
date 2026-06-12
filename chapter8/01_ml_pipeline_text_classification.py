# ============================================================================
# ML Pipeline: Text Classification with Spark MLlib
# ============================================================================
# This example demonstrates the core Estimator-Transformer pattern in Spark
# MLlib by building a complete text classification pipeline.
#
# Pipeline stages:
#   1. Tokenizer (Transformer)  – splits sentences into words
#   2. HashingTF (Transformer)  – converts words to numerical feature vectors
#   3. LogisticRegression (Estimator) – learns a classification model
#
# The trained PipelineModel is then used for inference on new data,
# illustrating how the same model can be applied to both batch and streaming
# DataFrames in production.
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - This example runs locally with synthetic data for demonstration
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import HashingTF, Tokenizer

spark = SparkSession.builder \
    .appName("MLPipelineTextClassification") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Step 1: Create synthetic training data
# ============================================================================
# Each row has a text sentence and a numeric label (1.0 = positive, 0.0 = negative).
training_data = spark.createDataFrame([
    (0, "spark is great for big data", 1.0),
    (1, "streaming makes real time analytics possible", 1.0),
    (2, "machine learning scales with spark", 1.0),
    (3, "this system is slow and unreliable", 0.0),
    (4, "the error rate is too high", 0.0),
    (5, "poor performance on large datasets", 0.0),
    (6, "great scalability and fault tolerance", 1.0),
    (7, "crashes frequently under load", 0.0),
], ["id", "text", "label"])

# ============================================================================
# Step 2: Define the Pipeline stages
# ============================================================================
# Tokenizer: splits text into words (stateless Transformer)
tokenizer = Tokenizer(inputCol="text", outputCol="words")

# HashingTF: converts word arrays into fixed-length feature vectors (Transformer)
hashingTF = HashingTF(inputCol="words", outputCol="features")

# LogisticRegression: the learning algorithm (Estimator)
lr = LogisticRegression(maxIter=10, regParam=0.001)

# Chain them into a Pipeline
pipeline = Pipeline(stages=[tokenizer, hashingTF, lr])

# ============================================================================
# Step 3: Train the Pipeline (Fit)
# ============================================================================
# pipeline.fit() runs each stage:
#   - Transformers pass data through unchanged
#   - Estimators learn from data and produce Transformers
# The result is a PipelineModel (a Transformer itself)
model = pipeline.fit(training_data)

print("Pipeline model trained successfully.")
print(f"Pipeline stages: {[type(s).__name__ for s in model.stages]}")

# ============================================================================
# Step 4: Create test data and run inference (Transform)
# ============================================================================
test_data = spark.createDataFrame([
    (10, "spark streaming is powerful"),
    (11, "the system failed again"),
    (12, "excellent performance at scale"),
    (13, "too many errors in production"),
], ["id", "text"])

# model.transform() applies tokenization, hashing, and prediction in one call
predictions = model.transform(test_data)

# Select only the relevant columns for output
output = predictions.select("id", "text", "prediction", "probability")
print("\n=== Predictions ===")
output.show(truncate=False)

# ============================================================================
# Step 5: Save and reload the model (Serialization)
# ============================================================================
import tempfile
import os

model_path = os.path.join(tempfile.mkdtemp(), "text_classification_model")
model.save(model_path)
print(f"\nModel saved to: {model_path}")

from pyspark.ml import PipelineModel
loaded_model = PipelineModel.load(model_path)

# Verify the loaded model produces the same results
loaded_predictions = loaded_model.transform(test_data)
print("\n=== Predictions from loaded model ===")
loaded_predictions.select("id", "text", "prediction").show(truncate=False)

spark.stop()
