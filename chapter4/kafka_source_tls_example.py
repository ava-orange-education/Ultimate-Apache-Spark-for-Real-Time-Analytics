import boto3        # AWS SDK for Python, used to interact with AWS services
import json         # Used to parse the JSON-formatted secret returned by AWS
from pyspark.sql import SparkSession

def get_kafka_credentials(secret_name: str, region: str = "us-east-1") -> dict:
    """Retrieve Kafka TLS credentials from AWS Secrets Manager at runtime."""

    # Create a boto3 client for AWS Secrets Manager in the specified region
    # The region must match where the secret was created in AWS
    client = boto3.client("secretsmanager", region_name=region)

    # Fetch the secret by its name or ARN (e.g., "prod/kafka/tls-credentials")
    # AWS Secrets Manager returns the secret as a JSON-encoded string
    response = client.get_secret_value(SecretId=secret_name)

    # Parse the JSON string into a Python dictionary and return it
    # The secret should contain keys: truststore_password, keystore_password, key_password
    return json.loads(response["SecretString"])


# Initialize the SparkSession - entry point for all Spark functionality
spark = SparkSession.builder.appName("KafkaSourceTLSSecurity").getOrCreate()

# Retrieve all Kafka TLS credentials from AWS Secrets Manager at runtime.
# This call happens once at job startup. Credentials are never stored
# in code or configuration files, keeping them out of version control.
kafka_creds = get_kafka_credentials("prod/kafka/tls-credentials")

# Enforce SSL/TLS encryption for all communication with Kafka brokers
# Truststore: contains the Kafka broker's public certificate
#   Used by Spark to verify the broker's identity (server authentication)
# Keystore: contains Spark's own certificate and private key
#   Used by the Kafka broker to verify Spark's identity (client authentication)
tls_kafka_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "secure_kafka_host1:9092,secure_kafka_host2:9092") \
    .option("subscribe", "secure_topic") \
    .option("kafka.security.protocol", "SSL") \
    .option("kafka.ssl.truststore.location", "/path/to/truststore.jks") \
    .option("kafka.ssl.truststore.password", kafka_creds["truststore_password"]) \
    .option("kafka.ssl.keystore.location", "/path/to/keystore.jks") \
    .option("kafka.ssl.keystore.password", kafka_creds["keystore_password"]) \
    .option("kafka.ssl.key.password", kafka_creds["key_password"]) \
    .load()

processed_df = tls_kafka_stream_df.selectExpr(
    "CAST(key AS STRING)",                      # Message key, used for partitioning
    "CAST(value AS STRING) AS message_payload"  # Actual message content
)

# Checkpoint location stores offsets and state for fault tolerance.
# Use a persistent path (S3, ADLS) in production instead of /tmp
query = processed_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("checkpointLocation", "/tmp/spark/secure_kafka_checkpoint") \
    .start()

query.awaitTermination()
