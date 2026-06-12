# ============================================================================
# Stream–Stream Join: Correlating Ad Impressions with Ad Clicks
# ============================================================================
# A stream–stream join matches events arriving on two independent streams.
# This is used when you need to correlate events that originate from
# different sources but share a common key and a temporal relationship.
#
# Example: An ad platform logs impressions (ad was shown) and clicks
# (user clicked on the ad) as two separate event streams. We want to
# join them to compute click-through attribution — which impressions
# led to clicks, and how quickly the user responded.
#
# Key requirements for stream–stream joins:
#   1. WATERMARKS on BOTH streams — Spark must know how late data can
#      arrive on each side to bound how long it keeps state.
#   2. A TIME RANGE CONDITION in the join — tells Spark the maximum
#      time gap between matching events (e.g., a click must occur
#      within 30 minutes of its impression). Without this, Spark would
#      retain every event forever, causing unbounded state growth.
#   3. Supported join types: inner, left outer, right outer, full outer.
#      Outer joins require watermarks to know when to emit NULL matches.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)
import os, shutil, json

spark = SparkSession.builder.appName("StreamStreamJoinExample").getOrCreate()

# ============================================================================
# 1. Prepare sample data for both streams
# ============================================================================

impressions_schema = StructType([
    StructField("impression_id", StringType(), False),
    StructField("ad_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("impression_time", TimestampType(), True),
])

clicks_schema = StructType([
    StructField("click_id", StringType(), False),
    StructField("ad_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("click_time", TimestampType(), True),
])

impressions_dir = "/tmp/stream_stream_join/impressions"
clicks_dir = "/tmp/stream_stream_join/clicks"
checkpoint_dir = "/tmp/stream_stream_join/checkpoints"

for d in (impressions_dir, clicks_dir, checkpoint_dir):
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)

# Impressions: ads shown to users
impressions_data = [
    {"impression_id": "imp-1", "ad_id": "ad-100", "user_id": "user-A", "impression_time": "2024-03-15T10:00:00"},
    {"impression_id": "imp-2", "ad_id": "ad-200", "user_id": "user-B", "impression_time": "2024-03-15T10:05:00"},
    {"impression_id": "imp-3", "ad_id": "ad-100", "user_id": "user-C", "impression_time": "2024-03-15T10:10:00"},
    {"impression_id": "imp-4", "ad_id": "ad-300", "user_id": "user-A", "impression_time": "2024-03-15T10:15:00"},
    {"impression_id": "imp-5", "ad_id": "ad-200", "user_id": "user-D", "impression_time": "2024-03-15T10:20:00"},
]

# Clicks: users clicking on ads they were shown
# Note: click for imp-3 is within 10 minutes; imp-2 click is within 20 minutes.
# No click for imp-4 or imp-5 (unclicked impressions).
clicks_data = [
    {"click_id": "clk-1", "ad_id": "ad-100", "user_id": "user-A", "click_time": "2024-03-15T10:02:00"},
    {"click_id": "clk-2", "ad_id": "ad-200", "user_id": "user-B", "click_time": "2024-03-15T10:25:00"},
    {"click_id": "clk-3", "ad_id": "ad-100", "user_id": "user-C", "click_time": "2024-03-15T10:12:00"},
]

with open(os.path.join(impressions_dir, "batch1.json"), "w") as f:
    for e in impressions_data:
        f.write(json.dumps(e) + "\n")

with open(os.path.join(clicks_dir, "batch1.json"), "w") as f:
    for e in clicks_data:
        f.write(json.dumps(e) + "\n")

# ============================================================================
# 2. Create the two streaming DataFrames
# ============================================================================
impressions_df = (
    spark.readStream
    .schema(impressions_schema)
    .json(impressions_dir)
    # Watermark: accept impressions arriving up to 30 minutes late
    .withWatermark("impression_time", "30 minutes")
    .alias("impressions")
)

clicks_df = (
    spark.readStream
    .schema(clicks_schema)
    .json(clicks_dir)
    # Watermark: accept clicks arriving up to 30 minutes late
    .withWatermark("click_time", "30 minutes")
    .alias("clicks")
)

# ============================================================================
# 3. Define the stream–stream join
# ============================================================================
# Join condition:
#   - Match on ad_id AND user_id (the same user who saw the ad clicked it)
#   - TIME RANGE: the click must occur AFTER the impression and within
#     30 minutes. This bounds the state Spark must retain.
#
# Without the time range condition, Spark would keep every impression and
# click in state indefinitely, waiting for a potential future match.
# The time constraint lets Spark discard impressions older than
# (current watermark - 30 minutes) and clicks that can no longer match.
joined_df = impressions_df.join(
    clicks_df,
    on=expr("""
        impressions.ad_id = clicks.ad_id
        AND impressions.user_id = clicks.user_id
        AND click_time >= impression_time
        AND click_time <= impression_time + INTERVAL 30 MINUTES
    """),
    how="inner"
)

# Calculate the response time (how quickly the user clicked after seeing the ad)
result_df = joined_df.select(
    col("impression_id"),
    col("click_id"),
    col("impressions.ad_id").alias("ad_id"),
    col("impressions.user_id").alias("user_id"),
    col("impression_time"),
    col("click_time"),
    (col("click_time").cast("long") - col("impression_time").cast("long")).alias("response_seconds")
)

# ============================================================================
# 4. Write the joined results
# ============================================================================
# append mode: emit each matched impression-click pair once, as finalized rows
query = (result_df.writeStream
         .outputMode("append")
         .format("console")
         .option("truncate", False)
         .option("checkpointLocation", checkpoint_dir)
         .start()
)

print("Stream-stream join query started.")
print("Impressions dir:", impressions_dir)
print("Clicks dir:", clicks_dir)

# ============================================================================
# Expected output (inner join):
#   imp-1 + clk-1: user-A saw ad-100 at 10:00, clicked at 10:02 (2 min)
#   imp-2 + clk-2: user-B saw ad-200 at 10:05, clicked at 10:25 (20 min)
#   imp-3 + clk-3: user-C saw ad-100 at 10:10, clicked at 10:12 (2 min)
#
# imp-4 and imp-5 have no matching click → not emitted in inner join.
# To detect unclicked impressions, use how="left_outer" which emits
# NULL on the click side after the watermark confirms no click will arrive.
# ============================================================================

query.awaitTermination()
