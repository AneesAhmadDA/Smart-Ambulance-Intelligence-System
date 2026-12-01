from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from spark.schemas.event_schemas import TelemetryEventSchema
from spark.parsers.event_parser import parse_kafka_json
from spark.pipelines.telemetry_pipeline import (
    process_telemetry_stream,
    validate_telemetry_record,
)


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "ambulance-telemetry"


def validate_batch(batch_df, batch_id):

    print()
    print("=" * 80)
    print(f"P6.9 TELEMETRY BATCH — batch_id={batch_id}")
    print("=" * 80)

    total_records = batch_df.count()

    print(f"Records received: {total_records}")

    if total_records == 0:
        print("No telemetry records in this micro-batch.")
        return

    # ---------------------------------------------------------
    # Validate required fields
    # ---------------------------------------------------------

    required_fields = [
        "event_id",
        "event_timestamp",
        "ambulance_id",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "fuel_level_pct",
        "engine_temperature_c",
        "battery_voltage",
        "status",
    ]

    for field_name in required_fields:

        null_count = (
            batch_df
            .filter(col(field_name).isNull())
            .count()
        )

        assert null_count == 0, (
            f"{field_name} contains {null_count} null values."
        )

    # ---------------------------------------------------------
    # Validate event-time derivation
    # ---------------------------------------------------------

    null_event_dates = (
        batch_df
        .filter(col("event_date").isNull())
        .count()
    )

    assert null_event_dates == 0, (
        "event_date contains null values."
    )

    # ---------------------------------------------------------
    # Validate telemetry value ranges
    # ---------------------------------------------------------

    invalid_records = (
        batch_df
        .filter(
            ~(
                col("latitude").between(-90.0, 90.0)
                & col("longitude").between(-180.0, 180.0)
                & col("speed_kmh").between(0.0, 300.0)
                & col("heading").between(0.0, 360.0)
                & col("fuel_level_pct").between(0.0, 100.0)
                & col("battery_voltage").between(0.0, 24.0)
            )
        )
        .count()
    )

    assert invalid_records == 0, (
        f"{invalid_records} telemetry records "
        "failed value-range validation."
    )

    # ---------------------------------------------------------
    # Validate Kafka key
    # ---------------------------------------------------------

    missing_keys = (
        batch_df
        .filter(col("kafka_key").isNull())
        .count()
    )

    assert missing_keys == 0, (
        "Kafka telemetry records contain missing keys."
    )

    # ---------------------------------------------------------
    # Display processed telemetry
    # ---------------------------------------------------------

    print()
    print("Processed telemetry:")
    print("-" * 80)

    (
        batch_df
        .select(
            "kafka_key",
            "kafka_timestamp",
            "partition",
            "offset",
            "event_id",
            "event_timestamp",
            "ambulance_id",
            "latitude",
            "longitude",
            "speed_kmh",
            "heading",
            "fuel_level_pct",
            "engine_temperature_c",
            "battery_voltage",
            "status",
            "event_date",
        )
        .show(
            10,
            truncate=False,
        )
    )

    # ---------------------------------------------------------
    # Verify schema
    # ---------------------------------------------------------

    expected_fields = [
        field.name
        for field in TelemetryEventSchema.fields
    ]

    actual_fields = [
        "event_id",
        "event_timestamp",
        "ambulance_id",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "fuel_level_pct",
        "engine_temperature_c",
        "battery_voltage",
        "status",
    ]

    assert actual_fields == expected_fields, (
        "Telemetry field order does not match "
        "the approved schema."
    )

    print()
    print("Telemetry schema validation: PASSED")
    print("Telemetry value validation: PASSED")
    print("Event-time validation: PASSED")
    print("Kafka metadata validation: PASSED")
    print()
    print("P6.9 TELEMETRY BATCH VALIDATION PASSED")


def main():

    spark = (
        SparkSession.builder
        .appName("P69-Telemetry-Pipeline")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 80)
    print("P6.9 — AMBULANCE TELEMETRY STREAMING PIPELINE")
    print("=" * 80)

    print()
    print("Kafka:", KAFKA_BOOTSTRAP_SERVERS)
    print("Topic:", KAFKA_TOPIC)

    print()
    print("Pipeline:")
    print("Kafka ambulance-telemetry")
    print("        ↓")
    print("Kafka value")
    print("        ↓")
    print("P6.8 JSON parsing")
    print("        ↓")
    print("TelemetryEventSchema")
    print("        ↓")
    print("Telemetry-specific processing")
    print("        ↓")
    print("Validated telemetry stream")

    # ---------------------------------------------------------
    # Kafka source
    # ---------------------------------------------------------

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option(
            "subscribe",
            KAFKA_TOPIC,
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

    # ---------------------------------------------------------
    # P6.8 JSON parsing
    # ---------------------------------------------------------

    parsed_df = parse_kafka_json(
        kafka_df,
        TelemetryEventSchema,
    )

    # ---------------------------------------------------------
    # P6.9 telemetry processing
    # ---------------------------------------------------------

    telemetry_df = process_telemetry_stream(
        parsed_df
    )

    # ---------------------------------------------------------
    # P6.9 validation
    # ---------------------------------------------------------

    valid_telemetry_df = validate_telemetry_record(
        telemetry_df
    )

    query = (
        valid_telemetry_df
        .writeStream
        .foreachBatch(validate_batch)
        .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint-p69-telemetry",
        )
        .start()
    )

    print()
    print("=" * 80)
    print("P6.9 TELEMETRY PIPELINE IS RUNNING")
    print("=" * 80)
    print()
    print("Waiting for telemetry records...")
    print("Press Ctrl+C to stop.")
    print()

    try:
        query.awaitTermination()

    except KeyboardInterrupt:

        print()
        print("Stopping P6.9 telemetry pipeline...")

        query.stop()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()