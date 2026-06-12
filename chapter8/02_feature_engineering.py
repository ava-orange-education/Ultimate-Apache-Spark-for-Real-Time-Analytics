# ============================================================================
# Feature Engineering for Streaming Data
# ============================================================================
# This example demonstrates the key feature engineering techniques used to
# prepare raw data for ML models in a streaming context:
#
#   1. Tokenizer         – splits text into words (stateless)
#   2. RegexTokenizer    – splits with custom regex patterns (stateless)
#   3. StringIndexer     – encodes categorical strings to indices (stateful)
#   4. OneHotEncoder     – converts indices to binary vectors
#   5. StandardScaler    – normalizes numerical features (stateful)
#   6. VectorAssembler   – merges all features into a single vector
#
# The critical pattern for streaming: fit Estimators (StringIndexer,
# StandardScaler) on a static batch dataset OFFLINE, then apply the
# resulting Transformer models to the live stream ONLINE.
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - This example runs locally with synthetic data for demonstration
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.ml.feature import (
    Tokenizer, RegexTokenizer, StringIndexer,
    OneHotEncoder, StandardScaler, VectorAssembler
)
from pyspark.ml import Pipeline
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("FeatureEngineeringStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Part 1: Tokenization (Stateless Transformers)
# ============================================================================
# These work identically on batch and streaming DataFrames because they
# do not need to "remember" anything from previous data.
print("=" * 60)
print("PART 1: Tokenization")
print("=" * 60)

text_df = spark.createDataFrame([
    ("Error in service layer",),
    ("Connection timeout occurred",),
    ("User login successful",),
    ("Disk space running low!!!",),
], ["value"])

# Basic Tokenizer: splits on whitespace
tokenizer = Tokenizer(inputCol="value", outputCol="words")
words_df = tokenizer.transform(text_df)
print("\nTokenizer output:")
words_df.select("value", "words").show(truncate=False)

# RegexTokenizer: splits on non-word characters, lowercases
regex_tokenizer = RegexTokenizer(
    inputCol="value", outputCol="regex_words",
    pattern="\\W+", toLowercase=True
)
regex_words_df = regex_tokenizer.transform(text_df)
print("RegexTokenizer output:")
regex_words_df.select("value", "regex_words").show(truncate=False)

# ============================================================================
# Part 2: Categorical Encoding (Stateful – Fit Offline)
# ============================================================================
# StringIndexer is an Estimator: it must scan the data to learn the mapping.
# In streaming, fit it on a representative static dataset first.
print("=" * 60)
print("PART 2: Categorical Encoding")
print("=" * 60)

# Simulate historical (static) data for fitting
static_historical_df = spark.createDataFrame([
    ("mobile", 12.5),
    ("desktop", 45.2),
    ("tablet", 23.1),
    ("mobile", 18.7),
    ("desktop", 55.0),
    ("mobile", 30.3),
    ("tablet", 15.8),
    ("desktop", 42.9),
], ["device_type", "session_duration"])

# Fit StringIndexer on static data to learn the category-to-index mapping
indexer = StringIndexer(inputCol="device_type", outputCol="device_index")
indexer_model = indexer.fit(static_historical_df)

# Configure to handle new, unseen labels safely in streaming
indexer_model.setHandleInvalid("keep")

print("StringIndexer labels:", indexer_model.labels)
indexed_df = indexer_model.transform(static_historical_df)
print("\nStringIndexer output:")
indexed_df.show()

# OneHotEncoder: converts index to binary vector
# (prevents algorithms from treating category 2 as "greater than" category 1)
encoder = OneHotEncoder(inputCol="device_index", outputCol="device_vec")
encoded_df = encoder.fit(indexed_df).transform(indexed_df)
print("OneHotEncoder output:")
encoded_df.select("device_type", "device_index", "device_vec").show(truncate=False)

# Demonstrate handling unseen categories (simulating streaming data)
new_data = spark.createDataFrame([
    ("mobile", 20.0),
    ("smartwatch", 5.0),  # Unseen category!
], ["device_type", "session_duration"])

new_indexed = indexer_model.transform(new_data)
print("Handling unseen category ('smartwatch'):")
new_indexed.show()

# ============================================================================
# Part 3: Feature Scaling (Stateful – Fit Offline)
# ============================================================================
# StandardScaler computes mean and std on training data, then applies
# the same fixed transformation to streaming data.
print("=" * 60)
print("PART 3: Feature Scaling")
print("=" * 60)

# First, assemble numerical features into a vector (required by StandardScaler)
num_assembler = VectorAssembler(
    inputCols=["session_duration"], outputCol="num_features"
)
assembled_df = num_assembler.transform(static_historical_df)

scaler = StandardScaler(
    inputCol="num_features", outputCol="scaled_features",
    withMean=True, withStd=True
)
scaler_model = scaler.fit(assembled_df)
print(f"Training mean: {scaler_model.mean}")
print(f"Training std:  {scaler_model.std}")

scaled_df = scaler_model.transform(assembled_df)
print("\nStandardScaler output:")
scaled_df.select("session_duration", "num_features", "scaled_features").show(truncate=False)

# ============================================================================
# Part 4: Complete Feature Engineering Pipeline
# ============================================================================
# Combine all transformations into a single Pipeline that can be saved
# and loaded in a streaming job.
print("=" * 60)
print("PART 4: Complete Feature Engineering Pipeline")
print("=" * 60)

pipeline = Pipeline(stages=[
    StringIndexer(inputCol="device_type", outputCol="device_idx"),
    OneHotEncoder(inputCol="device_idx", outputCol="device_vec"),
    VectorAssembler(inputCols=["session_duration"], outputCol="num_features"),
    StandardScaler(inputCol="num_features", outputCol="scaled_num",
                   withMean=True, withStd=True),
    VectorAssembler(inputCols=["device_vec", "scaled_num"], outputCol="features")
])

pipeline_model = pipeline.fit(static_historical_df)

# Apply the fitted pipeline (simulating what happens in a streaming job)
result = pipeline_model.transform(static_historical_df)
print("Complete pipeline output:")
result.select("device_type", "session_duration", "features").show(truncate=False)

# Save the pipeline model for use in streaming inference
import tempfile
import os

model_path = os.path.join(tempfile.mkdtemp(), "feature_pipeline_model")
pipeline_model.save(model_path)
print(f"\nPipeline model saved to: {model_path}")
print("This model can be loaded in a streaming job with PipelineModel.load()")

spark.stop()
