import os
import sys

# ============================================================
# MAKE THE LOCAL SPARK PACKAGE IMPORTABLE
# ============================================================

PROJECT_ROOT = os.path.dirname(
    os.path.dirname(
        os.path.abspath(__file__)
    )
)

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


from pyspark.sql import SparkSession


# ============================================================
# EXISTING VALIDATED P6.7 SCHEMAS
# ============================================================

from schemas.event_schemas import (
    TelemetryEventSchema,
    EmergencyEventSchema,
    DispatchEventSchema,
    HospitalCapacityEventSchema,
)


# ============================================================
# EXISTING VALIDATED P6.8 PARSER
# ============================================================

from parsers.event_parser import parse_kafka_json


# ============================================================
# EXISTING VALIDATED P6.9-P6.12 PIPELINES
# ============================================================

from pipelines.telemetry_pipeline import (
    process_telemetry_stream,
)

from pipelines.emergency_pipeline import (
    process_emergency_stream,
)

from pipelines.dispatch_pipeline import (
    process_dispatch_stream,
)

from pipelines.hospital_pipeline import (
    process_hospital_stream,
)


# ============================================================
# PHASE 9.4 - POSTGRESQL OPERATIONAL SERVING
# ============================================================

from postgres.postgres_operational_writer import (
    write_ambulance_current,
    write_emergency_current,
    write_dispatch_current,
    write_hospital_current,
)


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

HDFS_BASE = "hdfs://namenode:8020"

CHECKPOINT_BASE = (
    f"{HDFS_BASE}/data/spark_checkpoints"
)


# ============================================================
# PRODUCTION HDFS DESTINATIONS
# ============================================================

OUTPUT_PATHS = {
    "telemetry": (
        f"{HDFS_BASE}/data/ambulance_telemetry"
    ),
    "emergency": (
        f"{HDFS_BASE}/data/emergency_events"
    ),
    "dispatch": (
        f"{HDFS_BASE}/data/dispatch_events"
    ),
    "hospital": (
        f"{HDFS_BASE}/data/hospital_capacity"
    ),
}


# ============================================================
# DURABLE PRODUCTION CHECKPOINTS
# ============================================================

CHECKPOINT_PATHS = {
    "telemetry": (
        f"{CHECKPOINT_BASE}/telemetry"
    ),
    "emergency": (
        f"{CHECKPOINT_BASE}/emergency"
    ),
    "dispatch": (
        f"{CHECKPOINT_BASE}/dispatch"
    ),
    "hospital": (
        f"{CHECKPOINT_BASE}/hospital"
    ),
}


# ============================================================
# APPROVED KAFKA TOPICS
# ============================================================

TOPICS = {
    "telemetry": "ambulance-telemetry",
    "emergency": "emergency-events",
    "dispatch": "dispatch-events",
    "hospital": "hospital-capacity",
}


# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName(
        "AmbulanceRealTimeStreaming"
    )
    .master("local[4]")
    .config(
        "spark.sql.shuffle.partitions",
        "4",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# KAFKA STREAM CREATION
# ============================================================

def create_kafka_stream(topic):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option(
            "subscribe",
            topic,
        )
        .option(
            "startingOffsets",
            "earliest",
        )
        .option(
            "failOnDataLoss",
            "false",
        )
        .load()
    )


# ============================================================
# EXISTING PHASE 6 HDFS PARQUET BATCH WRITER
# ============================================================

def write_batch(
    batch_df,
    batch_id,
    output_path,
):

    if batch_df.isEmpty():
        return

    record_count = batch_df.count()

    (
        batch_df
        .write
        .mode("append")
        .format("parquet")
        .save(output_path)
    )

    print(
        f"[STREAM] "
        f"batch_id={batch_id} "
        f"records={record_count} "
        f"output={output_path}"
    )


# ============================================================
# PHASE 9.4 - TELEMETRY DUAL SINK
#
# Spark
#   ├── PostgreSQL operational.ambulance_current
#   └── HDFS / Parquet
# ============================================================

def write_telemetry_batch(
    batch_df,
    batch_id,
):

    if batch_df.isEmpty():
        return

    # PostgreSQL operational serving
    write_ambulance_current(
        batch_df,
        batch_id,
    )

    # Existing Phase 6 HDFS sink
    write_batch(
        batch_df,
        batch_id,
        OUTPUT_PATHS["telemetry"],
    )


# ============================================================
# PHASE 9.4 - EMERGENCY DUAL SINK
#
# Spark
#   ├── PostgreSQL operational.emergency_current
#   └── HDFS / Parquet
# ============================================================

def write_emergency_batch(
    batch_df,
    batch_id,
):

    if batch_df.isEmpty():
        return

    # PostgreSQL operational serving
    write_emergency_current(
        batch_df,
        batch_id,
    )

    # Existing Phase 6 HDFS sink
    write_batch(
        batch_df,
        batch_id,
        OUTPUT_PATHS["emergency"],
    )


# ============================================================
# PHASE 9.4 - DISPATCH DUAL SINK
#
# Dispatch information updates:
# operational.emergency_current
#
# Existing HDFS dispatch output remains unchanged.
# ============================================================

def write_dispatch_batch(
    batch_df,
    batch_id,
):

    if batch_df.isEmpty():
        return

    # PostgreSQL operational serving
    write_dispatch_current(
        batch_df,
        batch_id,
    )

    # Existing Phase 6 HDFS sink
    write_batch(
        batch_df,
        batch_id,
        OUTPUT_PATHS["dispatch"],
    )


# ============================================================
# PHASE 9.4 - HOSPITAL DUAL SINK
#
# Spark
#   ├── PostgreSQL operational.hospital_current
#   └── HDFS / Parquet
# ============================================================

def write_hospital_batch(
    batch_df,
    batch_id,
):

    if batch_df.isEmpty():
        return

    # PostgreSQL operational serving
    write_hospital_current(
        batch_df,
        batch_id,
    )

    # Existing Phase 6 HDFS sink
    write_batch(
        batch_df,
        batch_id,
        OUTPUT_PATHS["hospital"],
    )


# ============================================================
# TELEMETRY STREAM
# ============================================================

telemetry_kafka = create_kafka_stream(
    TOPICS["telemetry"]
)

telemetry_parsed = parse_kafka_json(
    telemetry_kafka,
    TelemetryEventSchema,
)

telemetry_processed = process_telemetry_stream(
    telemetry_parsed
)

telemetry_query = (
    telemetry_processed
    .writeStream
    .outputMode("append")
    .foreachBatch(
        write_telemetry_batch
    )
    .option(
        "checkpointLocation",
        CHECKPOINT_PATHS["telemetry"],
    )
    .start()
)


# ============================================================
# EMERGENCY STREAM
# ============================================================

emergency_kafka = create_kafka_stream(
    TOPICS["emergency"]
)

emergency_parsed = parse_kafka_json(
    emergency_kafka,
    EmergencyEventSchema,
)

emergency_processed = process_emergency_stream(
    emergency_parsed
)

emergency_query = (
    emergency_processed
    .writeStream
    .outputMode("append")
    .foreachBatch(
        write_emergency_batch
    )
    .option(
        "checkpointLocation",
        CHECKPOINT_PATHS["emergency"],
    )
    .start()
)


# ============================================================
# DISPATCH STREAM
# ============================================================

dispatch_kafka = create_kafka_stream(
    TOPICS["dispatch"]
)

dispatch_parsed = parse_kafka_json(
    dispatch_kafka,
    DispatchEventSchema,
)

dispatch_processed = process_dispatch_stream(
    dispatch_parsed
)

dispatch_query = (
    dispatch_processed
    .writeStream
    .outputMode("append")
    .foreachBatch(
        write_dispatch_batch
    )
    .option(
        "checkpointLocation",
        CHECKPOINT_PATHS["dispatch"],
    )
    .start()
)


# ============================================================
# HOSPITAL STREAM
# ============================================================

hospital_kafka = create_kafka_stream(
    TOPICS["hospital"]
)

hospital_parsed = parse_kafka_json(
    hospital_kafka,
    HospitalCapacityEventSchema,
)

hospital_processed = process_hospital_stream(
    hospital_parsed
)

hospital_query = (
    hospital_processed
    .writeStream
    .outputMode("append")
    .foreachBatch(
        write_hospital_batch
    )
    .option(
        "checkpointLocation",
        CHECKPOINT_PATHS["hospital"],
    )
    .start()
)


# ============================================================
# QUERY REGISTRY
# ============================================================

queries = [
    telemetry_query,
    emergency_query,
    dispatch_query,
    hospital_query,
]


# ============================================================
# STARTUP INFORMATION
# ============================================================

print()
print("=" * 70)
print(
    "AMBULANCE REAL-TIME STREAMING APPLICATION"
)
print("=" * 70)

print()
print("Phase 9.4 PostgreSQL Operational Serving: ENABLED")

print()
print("Kafka Bootstrap Server:")
print(
    f"  {KAFKA_BOOTSTRAP_SERVERS}"
)

print()
print("Kafka Topics:")

for name, topic in TOPICS.items():
    print(
        f"  {name}: {topic}"
    )

print()
print("HDFS Output Paths:")

for name, path in OUTPUT_PATHS.items():
    print(
        f"  {name}: {path}"
    )

print()
print("Durable Checkpoints:")

for name, path in CHECKPOINT_PATHS.items():
    print(
        f"  {name}: {path}"
    )

print()
print("PostgreSQL Operational Targets:")

print(
    "  telemetry -> operational.ambulance_current"
)

print(
    "  emergency -> operational.emergency_current"
)

print(
    "  dispatch  -> operational.emergency_current"
)

print(
    "  hospital  -> operational.hospital_current"
)

print()
print("Streaming Queries:")

for name, query in zip(
    TOPICS.keys(),
    queries,
):
    print(
        f"  {name}: "
        f"active={query.isActive}"
    )

print()
print("=" * 70)
print(
    "ALL FOUR STREAMS ARE RUNNING"
)
print(
    "PHASE 9.4 POSTGRESQL SERVING IS ENABLED"
)
print("=" * 70)
print()


# ============================================================
# KEEP APPLICATION RUNNING
# ============================================================

try:

    spark.streams.awaitAnyTermination()

except KeyboardInterrupt:

    print()
    print(
        "Stopping streaming application..."
    )

finally:

    for query in queries:

        if query.isActive:
            query.stop()

    spark.stop()

    print(
        "Ambulance streaming application stopped."
    )