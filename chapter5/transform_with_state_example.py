# ----------------------------------------------------------------------------
# User Sessionization with transformWithState
# ----------------------------------------------------------------------------
# PREREQUISITE: Requires Apache Spark 4.0+ (Databricks Runtime 16.3+ with
# the TWS preview, or DBR 17.0+). The transformWithState API is NOT available
# on Spark 3.x runtimes.
# ----------------------------------------------------------------------------
# This example demonstrates user session tracking using the
# transformWithState API. Events are grouped by user_id, and sessions
# are emitted when an inactivity timeout expires (no new events for
# a user within SESSION_TIMEOUT_MS).

from pyspark.sql import SparkSession, Row
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import (
   StructType, StructField, StringType,
   IntegerType, TimestampType
)
from typing import Iterator

spark = SparkSession.builder.appName("TransformWithStateExample").getOrCreate()

# ----------------------------------------------------------------------------
# Step 1: Define Schemas
# ----------------------------------------------------------------------------
# The state needs to hold all the information we need to track across
# micro-batches.

# What we store in our state for each user (as a ValueState)
state_schema = StructType([
    StructField("session_start", TimestampType(), False),
    StructField("last_seen", TimestampType(), False),
    StructField("actions_count", IntegerType(), False)
])

# What we output when a session is complete
output_schema = StructType([
    StructField("user_id", StringType(), False),
    StructField("session_start", TimestampType(), False),
    StructField("session_end", TimestampType(), False),
    StructField("actions_in_session", IntegerType(), False)
])

# ----------------------------------------------------------------------------
# Step 2: Implement the StatefulProcessor
# ----------------------------------------------------------------------------
# This is the core difference from the legacy API. Instead of a single
# function with GroupState, we define a class that extends StatefulProcessor
# with clearly separated lifecycle methods.

SESSION_TIMEOUT_MS = 10 * 60 * 1000  # 10 minutes in milliseconds

class SessionTracker(StatefulProcessor):

    def init(self, handle: StatefulProcessorHandle) -> None:
        """
        Called once when the processor is initialized.
        Declare all state variables here using the handle.
        """
        self.handle = handle

        # ValueState: stores a single value per key (the session info).
        # Unlike the legacy API's single GroupState object, you can create
        # MULTIPLE independent state variables per key using getValueState,
        # getListState, or getMapState.
        self.session_state = handle.getValueState(
            "session_info", state_schema
        )

    def handleInputRows(
        self, key, rows: Iterator[Row], timerValues
    ) -> Iterator[Row]:
        """
        Called when new input rows arrive for this key.

        With the row-based API, 'rows' is an Iterator[Row]. Each Row
        represents a single record, so there is no risk of materializing
        a huge Pandas DataFrame for hot keys. However, you should still
        avoid calling list(rows) for keys with extremely high volumes
        (e.g., bots, malfunctioning sensors) — iterate one at a time.
        """
        max_timestamp = None
        min_timestamp = None
        total_new_actions = 0

        for row in rows:
            total_new_actions += 1
            ts = row["timestamp"]
            if max_timestamp is None or ts > max_timestamp:
                max_timestamp = ts
            if min_timestamp is None or ts < min_timestamp:
                min_timestamp = ts

        if total_new_actions == 0:
            return iter([])

        # Update or create session state
        if self.session_state.exists():
            current = self.session_state.get()
            session_start = min(current[0], min_timestamp)  # Keep earliest
            last_seen = max(current[1], max_timestamp)
            actions_count = current[2] + total_new_actions
        else:
            session_start = min_timestamp   # Earliest event in first batch
            last_seen = max_timestamp       # Latest event in first batch
            actions_count = total_new_actions

        self.session_state.update((session_start, last_seen, actions_count))

        # Clear any existing timers and set a new one.
        # This "resets the inactivity clock" every time new data arrives.
        for timer in self.handle.listTimers():
            self.handle.deleteTimer(timer)

        self.handle.registerTimer(
            timerValues.getCurrentProcessingTimeInMs() + SESSION_TIMEOUT_MS
        )

        # No output yet — we only emit when the session times out
        return iter([])

    def handleExpiredTimer(
        self, key, timerValues, expiredTimerInfo
    ) -> Iterator[Row]:
        """
        Called when a registered timer expires (i.e., no new data arrived
        within SESSION_TIMEOUT_MS). This is where we finalize and emit
        the completed session.

        This SEPARATION of timeout handling from input processing is a key
        improvement over mapGroupsWithState, where both paths were mixed
        into a single function via the awkward state.hasTimedOut flag.
        """
        if self.session_state.exists():
            state = self.session_state.get()
            result = Row(
                user_id=key[0],
                session_start=state[0],
                session_end=state[1],
                actions_in_session=state[2]
            )
            # Clean up state to free memory
            self.session_state.clear()
            return iter([result])
        return iter([])

    def close(self) -> None:
        """Optional cleanup when the processor is shut down."""
        pass


# ----------------------------------------------------------------------------
# Step 3: Apply the Processor to the Stream
# ----------------------------------------------------------------------------
# Create a streaming source to simulate user activity events
source_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 2) \
    .load()

# Simulate user activity events with user_id, action, and timestamp columns
streaming_df = source_df.selectExpr(
    "CONCAT('user-', CAST(value % 5 AS STRING)) AS user_id",
    "CASE WHEN value % 4 = 0 THEN 'login' "
    "     WHEN value % 4 = 1 THEN 'view_page' "
    "     WHEN value % 4 = 2 THEN 'click_button' "
    "     ELSE 'search' END AS action",
    "timestamp"
)

completed_sessions_df = streaming_df \
    .groupBy("user_id") \
    .transformWithState(
        statefulProcessor=SessionTracker(),
        outputStructType=output_schema,
        outputMode="Append",
        timeMode="ProcessingTime",
    )

# Start the query
query = completed_sessions_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()
