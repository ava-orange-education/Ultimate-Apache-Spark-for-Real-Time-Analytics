# =========================================================================
# PREREQUISITES: Running the Event Hubs Example
#
# Unlike built-in sources like 'rate', connecting to Azure Event Hubs
# requires additional setup. Address the following before running this code.
#
# 1. JAR DEPENDENCY
#    The Event Hubs connector is not bundled with standard Spark.
#    Include it via spark-submit:
#
#    spark-submit \
#      --packages com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22 \
#      your_streaming_app.py
#
#    Or in your SparkSession:
#    spark = SparkSession.builder \
#        .appName("EventHubsSourceChapterExample") \
#        .config("spark.jars.packages",
#                "com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22") \
#        .getOrCreate()
#
#    Note: Verify the version matches your Spark and Scala versions.
#    For the latest connector version, check:
#    https://github.com/Azure/azure-event-hubs-spark
#
# 2. AZURE PERMISSIONS
#    The identity or connection string used must have the following
#    permissions on the Event Hubs namespace:
#    - Listen (to read events)
#    - Manage (required by some connector versions for partition metadata)
#
# 3. DATABRICKS
#    On Databricks, install the connector as a cluster library using
#    the Maven coordinate above. No spark-submit configuration needed.
# =========================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import json

# Initialize Spark Session
# Ensure the Event Hubs connector JAR is included via --packages
# or spark.jars.packages. See the Prerequisites section above.
spark = SparkSession.builder \
    .appName("EventHubsSourceChapterExample") \
    .getOrCreate()

# -------------------------------------------------------------------------
# CRITICAL: Connection String Must Be Encrypted
#
# The Event Hubs connector requires the connection string to be encrypted
# using EventHubsUtils.encrypt() before passing it as a configuration option.
# Passing the raw string directly will throw an IllegalArgumentException,
# which does not explicitly mention encryption, making it hard to diagnose.
#
# Raw string (what you copy from the Azure Portal):
# "Endpoint=sb://your-namespace.servicebus.windows.net/;SharedAccessKeyName=..."
#
# The encrypt() call below wraps it in the format the connector expects.
# -------------------------------------------------------------------------

# Raw connection string from the Azure Portal or Azure Key Vault
# In production, retrieve this from a secrets manager rather than
# hardcoding it here. See the Security note below.
event_hubs_connection_string = (
    "Endpoint=sb://<YOUR_NAMESPACE>.servicebus.windows.net/;"
    "SharedAccessKeyName=RootManageSharedAccessKey;"
    "SharedAccessKey=<YOUR_SHARED_ACCESS_KEY>;"
    "EntityPath=my-event-hub"
)

# Encrypt the connection string - this step is mandatory
# Skipping this or passing the raw string will cause an IllegalArgumentException
encrypted_connection_string = (
    spark.sparkContext
    ._jvm
    .org.apache.spark.eventhubs.EventHubsUtils
    .encrypt(event_hubs_connection_string)
)

# Build the Event Hubs configuration map
event_hubs_conf = {
    # Must use the encrypted connection string, not the raw one
    'eventhubs.connectionString': encrypted_connection_string,

    # Consumer group for reading events
    # '$Default' is created automatically by Azure Event Hubs
    # In production, create a dedicated consumer group to avoid
    # interfering with other consumers reading the same hub
    'eventhubs.consumerGroup': '$Default',

    # Starting position: offset -1 reads from the beginning of the stream
    # (equivalent to "earliest" in Kafka / "TRIM_HORIZON" in Kinesis)
    # Replace with a specific offset or timestamp in production
    'eventhubs.startingPosition': json.dumps({
        "offset": "-1",
        "sequenceNumber": -1,
        "enqueuedTime": None,
        "isInclusive": True
    }),

    # Maximum events to process per micro-batch
    # Tune based on your throughput and latency requirements
    'eventhubs.maxEventsPerTrigger': 1000
}

# Create a streaming DataFrame from Azure Event Hubs
# The format("eventhubs") connector is provided by the JAR dependency above
eventhubs_stream_df = spark.readStream \
    .format("eventhubs") \
    .options(**event_hubs_conf) \
    .load()

# Print the schema to inspect Event Hubs default fields
print("Event Hubs Stream DataFrame Schema:")
eventhubs_stream_df.printSchema()
# Expected schema:
# root
#  |-- body: binary (the event payload as a byte array)
#  |-- partition: string
#  |-- offset: string
#  |-- sequenceNumber: long
#  |-- enqueuedTime: timestamp
#  |-- publisher: string
#  |-- partitionKey: string
#  |-- properties: map
#  |-- systemProperties: map

# Extract and cast the binary 'body' column to string
# Assumes the producer serialized the payload as UTF-8 encoded text or JSON
processed_stream_df = eventhubs_stream_df.selectExpr(
    "CAST(body AS STRING) AS event_payload",  # Main event content
    "partition",                               # Which partition the event came from
    "offset",                                  # Position within the partition
    "sequenceNumber",                          # Ordered sequence within partition
    "enqueuedTime"                             # When the event arrived at Event Hubs
)

# Write to console for development and verification
# truncate=false ensures full event payloads are visible
# Default truncation cuts values at 20 characters, hiding most JSON payloads
# Use a persistent path (ADLS, Blob Storage) in production instead of /tmp
query = processed_stream_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/tmp/spark/eventhubs_source_checkpoint") \
    .start()

# Block the main thread to keep the streaming application alive
# Without this, a standalone script exits immediately after .start()
# killing the stream before it processes any events
query.awaitTermination()
