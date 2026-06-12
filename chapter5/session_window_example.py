"""
Session Window in PySpark Structured Streaming
================================================
A session window groups events based on periods of activity separated by
gaps of inactivity. Unlike fixed-size windows (tumbling/sliding), session
windows have dynamic sizes that adapt to the data pattern.

Use Cases:
- Web user session tracking
- IoT device monitoring
- Customer journey analysis
- Fraud detection patterns

IMPORTANT PRODUCTION CONSIDERATIONS:
1. Session windows are STATE-INTENSIVE and require watermarks to prevent memory leaks
2. High-cardinality streams (millions of users) need special configuration
   (see performance notes below)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    session_window, col, count, sum as _sum,
    avg, collect_list, unix_timestamp, round as sql_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, TimestampType
)
import os, shutil, json

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("SessionWindowExample") \
    .getOrCreate()

# ============================================================================
# Setup: Define schema and prepare sample data
# ============================================================================

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("activity", StringType(), True)
])

input_dir = "/tmp/session_window_input"
checkpoint_dir = "/tmp/session_window_checkpoint"

# Cleanup for repeatable runs (local testing)
for d in (input_dir, checkpoint_dir):
    if os.path.exists(d):
        shutil.rmtree(d)
os.makedirs(input_dir, exist_ok=True)

# Batch 1: Initial user activity events
# Alice has continuous activity (within 15-min gaps) forming one session.
# Bob has continuous activity forming one session.
batch1 = [
    {"user_id": "alice", "timestamp": "2024-01-01T10:00:00", "activity": "login"},
    {"user_id": "alice", "timestamp": "2024-01-01T10:05:00", "activity": "view_page"},
    {"user_id": "alice", "timestamp": "2024-01-01T10:08:00", "activity": "click_button"},
    {"user_id": "alice", "timestamp": "2024-01-01T10:09:00", "activity": "search"},
    {"user_id": "bob",   "timestamp": "2024-01-01T10:00:00", "activity": "login"},
    {"user_id": "bob",   "timestamp": "2024-01-01T10:03:00", "activity": "add_to_cart"},
    {"user_id": "bob",   "timestamp": "2024-01-01T10:06:00", "activity": "checkout"},
]

# Batch 2: Later activity after a gap — creates NEW sessions for both users.
# Alice returns after a 16-minute gap (> 15-min threshold) → new session.
# Bob returns after a 24-minute gap (> 15-min threshold) → new session.
batch2 = [
    {"user_id": "alice", "timestamp": "2024-01-01T10:25:00", "activity": "login"},
    {"user_id": "alice", "timestamp": "2024-01-01T10:27:00", "activity": "view_page"},
    {"user_id": "bob",   "timestamp": "2024-01-01T10:30:00", "activity": "login"},
]

with open(os.path.join(input_dir, "batch1.json"), "w") as f:
    for e in batch1:
        f.write(json.dumps(e) + "\n")

with open(os.path.join(input_dir, "batch2.json"), "w") as f:
    for e in batch2:
        f.write(json.dumps(e) + "\n")

# ============================================================================
# Streaming Pipeline: Session Window with 15-minute gap
# ============================================================================

df = spark.readStream.schema(schema).json(input_dir)

# CRITICAL: WATERMARK IS MANDATORY FOR SESSION WINDOWS IN PRODUCTION
#
# This example demonstrates session window mechanics but omits .withWatermark()
# for simplicity. In PRODUCTION, you MUST add a watermark:
#
#   df = df.withWatermark("timestamp", "30 minutes")
#
# Why watermarks are critical for session windows:
# 1. Without watermark: Spark tracks every user_id's session state FOREVER
#    -> permanent memory leak as state grows unbounded
# 2. With watermark: Spark knows "no more events will arrive older than X"
#    -> allows closing sessions and purging state from memory
# 3. In Append mode: sessions are only emitted AFTER the watermark moves
#    past session_end (ensuring the session won't receive more events)
#
# Rule of thumb: Set watermark > gap_duration to allow late data
# Example: For 15-min gap, use 30-min watermark
#
# For PRODUCTION streaming, uncomment this line:
# df = df.withWatermark("timestamp", "30 minutes")

# Apply session window with 15-minute gap
# If no activity occurs within 15 minutes, a new session begins
session_df = df.groupBy(
    col("user_id"),
    session_window(col("timestamp"), "15 minutes")
).agg(
    count("*").alias("activity_count"),
    collect_list("activity").alias("activities"),
    col("session_window.start").alias("session_start"),
    col("session_window.end").alias("session_end")
)

# Write to console in complete mode for demonstration
query = (session_df.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", False)
         .option("checkpointLocation", checkpoint_dir)
         .start()
)

print("Session window query started. Drop additional JSON files into:", input_dir)

# ============================================================================
# Expected output (4 sessions detected):
#
# alice session 1: 10:00–10:24 (4 activities: login, view_page, click_button, search)
# alice session 2: 10:25–10:42 (2 activities: login, view_page)
# bob   session 1: 10:00–10:21 (3 activities: login, add_to_cart, checkout)
# bob   session 2: 10:30–10:45 (1 activity: login)
#
# The 15-minute gap threshold means each session's end time extends
# 15 minutes beyond the last event in that session.
# ============================================================================

# ============================================================================
# PERFORMANCE CONSIDERATIONS FOR HIGH-CARDINALITY STREAMS
#
# Session windows are significantly MORE EXPENSIVE than tumbling/sliding windows
# because the state store must:
# 1. Track every active user_id (or grouping key)
# 2. Store current session boundaries for each key
# 3. Merge sessions when new events extend the gap window
# 4. Perform expensive state lookups and updates on every event
#
# For HIGH-CARDINALITY streams (millions of users), consider:
#
# A. Increase Shuffle Partitions (avoid hotspots):
#    spark.conf.set("spark.sql.shuffle.partitions", "400")
#
# B. Use RocksDB State Store (for large state that exceeds memory):
#    spark.conf.set("spark.sql.streaming.stateStore.providerClass",
#                   "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
#
# C. Monitor State Store Metrics:
#    - stateMemory: Total state size in memory
#    - numStateStoreInstances: Number of state partitions
#    - High GC pauses: Indicates memory pressure from session merges
#
# D. Alternative Patterns for Extreme Scale:
#    - Pre-aggregate at source to reduce cardinality
#    - Use approximate algorithms (HyperLogLog) for counts
#    - Partition data by region/tenant before sessionization
# ============================================================================

query.awaitTermination()
