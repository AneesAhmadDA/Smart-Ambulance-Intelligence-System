from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from spark.schemas.event_schemas import (
    EmergencyEventSchema,
    DispatchEventSchema,
    HospitalCapacityEventSchema,
)

from spark.parsers.event_parser import parse_kafka_json

from spark.pipelines.emergency_pipeline import (
    process_emergency_stream,
    validate_emergency_record,
)

from spark.pipelines.dispatch_pipeline import (
    process_dispatch_stream,
    validate_dispatch_record,
)

from spark.pipelines.hospital_pipeline import (
    process_hospital_stream,
    validate_hospital_record,
)


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"


def validate_required_fields(
    batch_df,
    fields,
):
    for field_name in fields:

        null_count = (
            batch_df
            .filter(col(field_name).isNull())
            .count()
        )

        assert null_count == 0, (
            f"{field_name} contains "
            f"{null_count} null values."
        )


def validate_common(
    batch_df,
    required_fields,
):

    validate_required_fields(
        batch_df,
        required_fields,
    )

    null_dates = (
        batch_df
        .filter(col("event_date").isNull())
        .count()
    )

    assert null_dates == 0, (
        "event_date contains null values."
    )

    missing_keys = (
        batch_df
        .filter(col("kafka_key").isNull())
        .count()
    )

    assert missing_keys == 0, (
        "Kafka key contains null values."
    )


def validate_emergency_batch(batch_df, batch_id):

    print()
    print("=" * 80)
    print(f"P6.10 EMERGENCY BATCH — batch_id={batch_id}")
    print("=" * 80)

    count = batch_df.count()

    print(f"Records received: {count}")

    if count == 0:
        return

    fields = [
        "event_id",
        "event_timestamp",
        "incident_id",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
    ]

    validate_common(batch_df, fields)

    invalid_coordinates = (
        batch_df
        .filter(
            ~(
                col("latitude").between(-90.0, 90.0)
                & col("longitude").between(-180.0, 180.0)
            )
        )
        .count()
    )

    assert invalid_coordinates == 0

    print()
    print("Processed emergency events:")
    print("-" * 80)

    batch_df.select(
        "kafka_key",
        "partition",
        "offset",
        "event_id",
        "event_timestamp",
        "incident_id",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
        "event_date",
    ).show(
        10,
        truncate=False,
    )

    print("Emergency schema validation: PASSED")
    print("Emergency value validation: PASSED")
    print("Emergency event-time validation: PASSED")
    print("Emergency Kafka metadata validation: PASSED")
    print()
    print("P6.10 EMERGENCY PIPELINE VALIDATION PASSED")


def validate_dispatch_batch(batch_df, batch_id):

    print()
    print("=" * 80)
    print(f"P6.11 DISPATCH BATCH — batch_id={batch_id}")
    print("=" * 80)

    count = batch_df.count()

    print(f"Records received: {count}")

    if count == 0:
        return

    fields = [
        "event_id",
        "event_timestamp",
        "incident_id",
        "ambulance_id",
        "event_type",
        "priority",
        "dispatch_center_id",
    ]

    validate_common(batch_df, fields)

    print()
    print("Processed dispatch events:")
    print("-" * 80)

    batch_df.select(
        "kafka_key",
        "partition",
        "offset",
        "event_id",
        "event_timestamp",
        "incident_id",
        "ambulance_id",
        "event_type",
        "priority",
        "dispatch_center_id",
        "event_date",
    ).show(
        10,
        truncate=False,
    )

    print("Dispatch schema validation: PASSED")
    print("Dispatch value validation: PASSED")
    print("Dispatch event-time validation: PASSED")
    print("Dispatch Kafka metadata validation: PASSED")
    print()
    print("P6.11 DISPATCH PIPELINE VALIDATION PASSED")


def validate_hospital_batch(batch_df, batch_id):

    print()
    print("=" * 80)
    print(f"P6.12 HOSPITAL BATCH — batch_id={batch_id}")
    print("=" * 80)

    count = batch_df.count()

    print(f"Records received: {count}")

    if count == 0:
        return

    fields = [
        "event_id",
        "event_timestamp",
        "hospital_id",
        "emergency_beds_total",
        "emergency_beds_available",
        "icu_beds_total",
        "icu_beds_available",
        "status",
    ]

    validate_common(batch_df, fields)

    invalid_beds = (
        batch_df
        .filter(
            ~(
                (col("emergency_beds_total") >= 0)
                & (
                    col("emergency_beds_available")
                    <= col("emergency_beds_total")
                )
                & (col("icu_beds_total") >= 0)
                & (
                    col("icu_beds_available")
                    <= col("icu_beds_total")
                )
            )
        )
        .count()
    )

    assert invalid_beds == 0, (
        f"{invalid_beds} hospital records "
        "failed bed-capacity validation."
    )

    print()
    print("Processed hospital capacity events:")
    print("-" * 80)

    batch_df.select(
        "kafka_key",
        "partition",
        "offset",
        "event_id",
        "event_timestamp",
        "hospital_id",
        "emergency_beds_total",
        "emergency_beds_available",
        "icu_beds_total",
        "icu_beds_available",
        "status",
        "event_date",
    ).show(
        10,
        truncate=False,
    )

    print("Hospital schema validation: PASSED")
    print("Hospital capacity validation: PASSED")
    print("Hospital event-time validation: PASSED")
    print("Hospital Kafka metadata validation: PASSED")
    print()
    print("P6.12 HOSPITAL PIPELINE VALIDATION PASSED")


def main():

    spark = (
        SparkSession.builder
        .appName("P610-P612-Remaining-Pipelines")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 80)
    print("P6.10 / P6.11 / P6.12")
    print("REMAINING EVENT STREAMING PIPELINES")
    print("=" * 80)

    configurations = [
        (
            "emergency-events",
            EmergencyEventSchema,
            process_emergency_stream,
            validate_emergency_record,
            validate_emergency_batch,
            "/tmp/spark-checkpoint-p610-emergency",
        ),
        (
            "dispatch-events",
            DispatchEventSchema,
            process_dispatch_stream,
            validate_dispatch_record,
            validate_dispatch_batch,
            "/tmp/spark-checkpoint-p611-dispatch",
        ),
        (
            "hospital-capacity",
            HospitalCapacityEventSchema,
            process_hospital_stream,
            validate_hospital_record,
            validate_hospital_batch,
            "/tmp/spark-checkpoint-p612-hospital",
        ),
    ]

    queries = []

    for (
        topic,
        schema,
        processor,
        validator,
        batch_validator,
        checkpoint,
    ) in configurations:

        print()
        print(f"Starting pipeline: {topic}")

        kafka_df = (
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

        parsed_df = parse_kafka_json(
            kafka_df,
            schema,
        )

        processed_df = processor(parsed_df)

        valid_df = validator(processed_df)

        query = (
            valid_df
            .writeStream
            .foreachBatch(batch_validator)
            .option(
                "checkpointLocation",
                checkpoint,
            )
            .start()
        )

        queries.append(query)

    print()
    print("=" * 80)
    print("P6.10 / P6.11 / P6.12 PIPELINES ARE RUNNING")
    print("=" * 80)
    print()
    print("Waiting for Kafka records...")
    print("Press Ctrl+C to stop.")

    try:
        queries[0].awaitTermination()

    except KeyboardInterrupt:

        print()
        print("Stopping remaining pipelines...")

        for query in queries:
            query.stop()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()