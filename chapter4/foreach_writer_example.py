from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr

spark = SparkSession.builder.appName("ForeachWriterExample").getOrCreate()

# =========================================================================
# CRITICAL: Python Serialization (Pickling) Requirements for foreach
#
# When using the foreach sink, Spark serializes (pickles) the writer object
# on the Driver and ships it to each Executor before calling open().
# This has a critical implication:
#
# The __init__ method runs on the DRIVER.
# The open(), process(), and close() methods run on the EXECUTORS.
#
# Any object that cannot be serialized by Python's pickle module
# (e.g., active database connections, file handles, network sockets)
# will cause a PicklingError if assigned as instance attributes in __init__.
#
# WRONG: Initializing a connection in __init__ (will fail with PicklingError)
#
#   class KeyValueWriter:
#       def __init__(self):
#           self.client = KeyValueClient("kv-store.example.com:6379")
#           # Active connection cannot be pickled and shipped to Executors!
#
# CORRECT: Initializing the connection inside open() (this example)
#
#   class KeyValueWriter:
#       def __init__(self):
#           self.connection_string = "kv-store.example.com:6379"
#           # Only serializable config is stored here, not active connections
#
#       def open(self, partition_id, epoch_id):
#           self.client = KeyValueClient(self.connection_string)
#           # Connection is created here, on the Executor, after deserialization
#
# Rule: __init__ should contain ONLY serializable configuration values
#       (strings, integers, booleans). All connections and resources
#       must be initialized inside open().
# =========================================================================


# A fictional client for a key-value store
class KeyValueClient:
    def __init__(self, connection_string):
        print(f"Initializing connection: {connection_string}")
        self.connection = f"CONNECTED_TO_{connection_string}"
        self.is_closed = False

    def put(self, key, value):
        if self.is_closed:
            raise Exception("Connection is closed.")
        print(f"PUT key={key}, value={value}")

    def close(self):
        print("Closing connection.")
        self.is_closed = True


# Define the custom writer for the foreach sink
class KeyValueWriter:
    def __init__(self):
        # IMPORTANT: Store only serializable configuration here.
        # This method runs on the Driver and the object is then pickled
        # and shipped to each Executor. Do NOT create connections here.
        self.connection_string = "kv-store.example.com:6379"
        self.client = None  # Explicitly set to None; initialized in open()

    def open(self, partition_id, epoch_id):
        # This method is called once per partition, per micro-batch,
        # AFTER the object has been deserialized on the Executor.
        # This is the correct place to initialize connections, file handles,
        # or any other non-serializable resources.
        print(f"Opening connection for partition {partition_id}, epoch {epoch_id}")
        self.client = KeyValueClient(self.connection_string)
        return True  # Signal that initialization was successful

    def process(self, row):
        # Called for each row in the partition, after open() completes.
        # The row object is a PySpark Row, accessible by field name.
        self.client.put(row.user_id, row.profile_json)

    def close(self, error):
        # Called after all rows in the partition are processed.
        # Always close connections here to prevent resource leaks,
        # regardless of whether an error occurred.
        if self.client:
            self.client.close()
        if error:
            print(f"An error occurred: {error}")


# ============================================================
# Create a streaming source to simulate user profile updates
# ============================================================

# Use the rate source to simulate user update events
source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 2) \
    .load()

# Simulate user profile updates with user_id and profile_json columns
user_updates_df = source_df.selectExpr(
    "CONCAT('user-', CAST(value % 10 AS STRING)) AS user_id",
    "CONCAT('{\"name\": \"User ', CAST(value % 10 AS STRING), '\", \"active\": true}') AS profile_json"
)

# Define the streaming query using foreach with the custom writer
streaming_query = user_updates_df.writeStream \
    .foreach(KeyValueWriter()) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/foreach_writer_example/checkpoints") \
    .start()

streaming_query.awaitTermination()
