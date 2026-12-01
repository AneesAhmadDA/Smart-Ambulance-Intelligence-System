from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from spark.schemas.event_schemas import (
    TelemetryEventSchema,
    EmergencyEventSchema,
    DispatchEventSchema,
    HospitalCapacityEventSchema,
)

from spark.parsers.event_parser import parse_kafka_json


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"


TOPIC_CONFIGS = [
    (
        "ambulance-telemetry",
        "TelemetryEventSchema",
        TelemetryEventSchema,
    ),
    (
        "emergency-events",
        "EmergencyEventSchema",
        EmergencyEventSchema,
    ),
    (
        "dispatch-events",
        "DispatchEventSchema",
        DispatchEventSchema,
    ),
    (
        "hospital-capacity",
        "HospitalCapacityEventSchema",
        HospitalCapacityEventSchema,
    ),
]


def validate_batch(batch_df, schema_name, schema):

    print()
    print("=" * 70)
    print(f"VALIDATING: {schema_name}")
    print("=" * 70)

    total_records = batch_df.count()

    print(f"Records received: {total_records}")

    if total_records == 0:
        print("No records received in this micro-batch.")
        return

    # ---------------------------------------------------------
    # Validate JSON parsing itself
    # ---------------------------------------------------------

    null_events = (
        batch_df
        .filter(col("event").isNull())
        .count()
    )

    assert null_events == 0, (
        f"{schema_name}: {null_events} records failed JSON parsing."
    )

    # ---------------------------------------------------------
    # Validate every required field
    # ---------------------------------------------------------

    for field in schema.fields:

        field_name = field.name

        null_count = (
            batch_df
            .filter(
                col(f"event.{field_name}").isNull()
            )
            .count()
        )

        assert null_count == 0, (
            f"{schema_name}.{field_name} contains "
            f"{null_count} null values."
        )

    # ---------------------------------------------------------
    # Display parsed event
    # ---------------------------------------------------------

    print()
    print("Parsed structured event:")
    print("-" * 70)

    (
        batch_df
        .select(
            "kafka_key",
            "kafka_timestamp",
            "partition",
            "offset",
            "event",
        )
        .show(
            5,
            truncate=False,
        )
    )

    print(f"{schema_name}: JSON parsing PASSED")


def main():

    spark = (
        SparkSession.builder
        .appName("P68-Kafka-JSON-Parsing")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 70)
    print("P6.8 — Kafka JSON Parsing Validation")
    print("=" * 70)
    print()
    print("Kafka bootstrap:", KAFKA_BOOTSTRAP_SERVERS)
    print()
    print("Processing:")
    print("Kafka value bytes")
    print("    ↓")
    print("CAST(value AS STRING)")
    print("    ↓")
    print("from_json(...)")
    print("    ↓")
    print("Explicit Spark Event Schema")
    print()

    queries = []

    for topic, schema_name, schema in TOPIC_CONFIGS:

        print(f"Starting stream for topic: {topic}")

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

        query = (
            parsed_df
            .writeStream
            .foreachBatch(
                lambda batch_df, batch_id,
                       schema_name=schema_name,
                       schema=schema:
                    validate_batch(
                        batch_df,
                        schema_name,
                        schema,
                    )
            )
            .option(
                "checkpointLocation",
                f"/tmp/spark-checkpoint-p68-{topic}",
            )
            .start()
        )

        queries.append(query)

    print()
    print("=" * 70)
    print("All four P6.8 streaming queries are running.")
    print("Waiting for Kafka records...")
    print("=" * 70)
    print()

    try:
        queries[0].awaitTermination()

    except KeyboardInterrupt:

        print()
        print("Stopping P6.8 streaming queries...")

        for query in queries:
            query.stop()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()