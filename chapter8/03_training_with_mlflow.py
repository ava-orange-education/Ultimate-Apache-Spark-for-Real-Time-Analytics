# ============================================================================
# Offline Training with MLflow Model Registry
# ============================================================================
# This example demonstrates the offline training phase of a streaming ML
# system. It trains a Spark ML Pipeline (StringIndexer + VectorAssembler +
# RandomForestClassifier) on historical batch data, logs the trained model
# to MLflow, and registers it in the MLflow Model Registry.
#
# In production, the registered model would be loaded in a separate
# streaming inference job using:
#   mlflow.spark.load_model("models:/FraudClassifier/Production")
#
# This separation of training and serving is the foundation of the
# "Train Offline, Serve Online" pattern described in the chapter.
#
# PREREQUISITES:
#   - PySpark 3.x or later
#   - MLflow
#   - This example runs locally with synthetic data and a local MLflow
#     tracking server (file-based)
#   - On Databricks shared clusters, set MLFLOW_DFS_TMP to a UC volume path:
#     import os; os.environ["MLFLOW_DFS_TMP"] = "/Volumes/<catalog>/<schema>/<volume>/mlflow_tmp"
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
import mlflow
import mlflow.spark
import tempfile
import os

spark = SparkSession.builder \
    .appName("OfflineTrainingMLflow") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# Step 1: Create synthetic historical training data
# ============================================================================
# Simulating a fraud detection dataset with:
#   - category: merchant category (categorical feature)
#   - value: transaction amount (numerical feature)
#   - label: 1.0 = fraudulent, 0.0 = legitimate
historical_batch_df = spark.createDataFrame([
    ("electronics", 1500.0, 1.0),
    ("grocery", 45.0, 0.0),
    ("electronics", 2200.0, 1.0),
    ("grocery", 32.0, 0.0),
    ("travel", 800.0, 0.0),
    ("electronics", 3500.0, 1.0),
    ("grocery", 28.0, 0.0),
    ("travel", 5000.0, 1.0),
    ("electronics", 50.0, 0.0),
    ("travel", 150.0, 0.0),
    ("grocery", 60.0, 0.0),
    ("electronics", 4200.0, 1.0),
    ("travel", 4500.0, 1.0),
    ("grocery", 15.0, 0.0),
    ("travel", 200.0, 0.0),
    ("electronics", 1800.0, 1.0),
], ["category", "value", "label"])

print("Training data:")
historical_batch_df.show()
print(f"Total records: {historical_batch_df.count()}")
print(f"Fraud: {historical_batch_df.filter('label = 1.0').count()}, "
      f"Legit: {historical_batch_df.filter('label = 0.0').count()}")

# ============================================================================
# Step 2: Define the ML Pipeline stages
# ============================================================================
# StringIndexer: converts "category" string to a numeric index (Estimator)
indexer = StringIndexer(inputCol="category", outputCol="cat_idx")

# VectorAssembler: merges cat_idx and value into a single feature vector
assembler = VectorAssembler(inputCols=["cat_idx", "value"], outputCol="features")

# RandomForestClassifier: the learning algorithm (Estimator)
rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    numTrees=20,
    maxDepth=5,
    seed=42
)

pipeline = Pipeline(stages=[indexer, assembler, rf])

# ============================================================================
# Step 3: Train the pipeline and evaluate
# ============================================================================
model = pipeline.fit(historical_batch_df)

# Run predictions on training data to check the model
train_predictions = model.transform(historical_batch_df)
print("\nTraining predictions:")
train_predictions.select("category", "value", "label", "prediction", "probability").show(truncate=False)

# Evaluate using AUC
evaluator = BinaryClassificationEvaluator(
    labelCol="label",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
)
auc = evaluator.evaluate(train_predictions)
print(f"Training AUC: {auc:.4f}")

# ============================================================================
# Step 4: Log the model to MLflow
# ============================================================================
# Set a local tracking URI for demonstration
tracking_uri = os.path.join(tempfile.mkdtemp(), "mlruns")
mlflow.set_tracking_uri(f"file://{tracking_uri}")
mlflow.set_experiment("FraudDetection")

print(f"\nMLflow tracking URI: {tracking_uri}")

with mlflow.start_run() as run:
    # Log parameters
    mlflow.log_param("num_trees", 20)
    mlflow.log_param("max_depth", 5)
    mlflow.log_param("training_records", historical_batch_df.count())

    # Log metrics
    mlflow.log_metric("training_auc", auc)

    # Log the entire Spark ML pipeline model
    mlflow.spark.log_model(model, "fraud_classifier_model")

    run_id = run.info.run_id
    print(f"MLflow Run ID: {run_id}")
    print(f"Model artifact logged as: fraud_classifier_model")

    # Register the model in the Model Registry
    model_uri = f"runs:/{run_id}/fraud_classifier_model"
    registered = mlflow.register_model(model_uri, "FraudClassifier")
    print(f"Registered model: {registered.name}, version: {registered.version}")

# ============================================================================
# Step 5: Load the registered model and verify inference
# ============================================================================
# In a real streaming job, you would load the model like this:
#   production_model = mlflow.spark.load_model("models:/FraudClassifier/Production")
# For local testing, we load by run ID:
loaded_model = mlflow.spark.load_model(f"runs:/{run_id}/fraud_classifier_model")

# Simulate new incoming data (as if from a stream)
new_transactions = spark.createDataFrame([
    ("electronics", 3000.0),
    ("grocery", 25.0),
    ("travel", 4800.0),
], ["category", "value"])

predictions = loaded_model.transform(new_transactions)
print("\n=== Inference on new transactions (simulated stream) ===")
predictions.select("category", "value", "prediction", "probability").show(truncate=False)

spark.stop()
