from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from spark.schemas.event_schemas import (
    TelemetryEventSchema,
    EmergencyEventSchema,
    DispatchEventSchema,
    HospitalCapacityEventSchema,
)

from spark.parsers.event_parser import parse_kafka_json

from spark.pipelines.telemetry_pipeline import (
    process_telemetry_stream,
    validate_telemetry_record,
)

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

from spark.writers.hdfs_parquet_writer import (
    write_parquet_batch,
)


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

HDFS_BASE_PATH = "hdfs://namenode:8020/data"

OUTPUT_PATHS = {
    "telemetry": f"{HDFS_BASE_PATH}/ambulance_telemetry",
    "emergency": f"{HDFS_BASE_PATH}/emergency_events",
    "dispatch": f"{HDFS_BASE_PATH}/dispatch_events",
    "hospital": f"{HDFS_BASE_PATH}/hospital_capacity",
}


def validate_written_parquet(
    spark,
    output_path,
    pipeline_name,
):
    print()
    print("=" * 80)
    print(f"VALIDATING HDFS PARQUET — {pipeline_name.upper()}")
    print("=" * 80)

    df = spark.read.parquet(output_path)

    record_count = df.count()

    print(f"Records written to HDFS: {record_count}")

    if record_count <= 0:
        raise AssertionError(
            f"{pipeline_name}: no records found in HDFS"
        )

    print()
    print("Parquet schema:")
    df.printSchema()

    print()
    print("Sample records:")
    df.show(10, truncate=False)

    print(
        f"{pipeline_name.capitalize()} HDFS Parquet read validation: PASSED"
    )

    return record_count


def validate_telemetry_batch(batch_df, batch_id):
    print()
    print("=" * 80)
    print(f"P6.13 TELEMETRY BATCH — batch_id={batch_id}")
    print("=" * 80)

    if batch_df.count() == 0:
        return

    validated_df = validate_telemetry_record(batch_df)

    invalid_count = (
        batch_df.count() - validated_df.count()
    )

    if invalid_count != 0:
        raise AssertionError(
            f"Telemetry validation failed: "
            f"{invalid_count} invalid records"
        )

    write_parquet_batch(
        batch_df,
        OUTPUT_PATHS["telemetry"],
    )

    print(
        f"Telemetry records written: {batch_df.count()}"
    )


def validate_emergency_batch(batch_df, batch_id):
    print()
    print("=" * 80)
    print(f"P6.13 EMERGENCY BATCH — batch_id={batch_id}")
    print("=" * 80)

    if batch_df.count() == 0:
        return

    validated_df = validate_emergency_record(batch_df)

    invalid_count = (
        batch_df.count() - validated_df.count()
    )

    if invalid_count != 0:
        raise AssertionError(
            f"Emergency validation failed: "
            f"{invalid_count} invalid records"
        )

    write_parquet_batch(
        batch_df,
        OUTPUT_PATHS["emergency"],
    )

    print(
        f"Emergency records written: {batch_df.count()}"
    )


def validate_dispatch_batch(batch_df, batch_id):
    print()
    print("=" * 80)
    print(f"P6.13 DISPATCH BATCH — batch_id={batch_id}")
    print("=" * 80)

    if batch_df.count() == 0:
        return

    validated_df = validate_dispatch_record(batch_df)

    invalid_count = (
        batch_df.count() - validated_df.count()
    )

    if invalid_count != 0:
        raise AssertionError(
            f"Dispatch validation failed: "
            f"{invalid_count} invalid records"
        )

    write_parquet_batch(
        batch_df,
        OUTPUT_PATHS["dispatch"],
    )

    print(
        f"Dispatch records written: {batch_df.count()}"
    )


def validate_hospital_batch(batch_df, batch_id):
    print()
    print("=" * 80)
    print(f"P6.13 HOSPITAL BATCH — batch_id={batch_id}")
    print("=" * 80)

    if batch_df.count() == 0:
        return

    validated_df = validate_hospital_record(batch_df)

    invalid_count = (
        batch_df.count() - validated_df.count()
    )

    if invalid_count != 0:
        raise AssertionError(
            f"Hospital validation failed: "
            f"{invalid_count} invalid records"
        )

    write_parquet_batch(
        batch_df,
        OUTPUT_PATHS["hospital"],
    )

    print(
        f"Hospital records written: {batch_df.count()}"
    )


def create_kafka_stream(spark, topic):
    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def main():
    spark = (
        SparkSession.builder
        .appName("P613-HDFS-Parquet-Output")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 80)
    print("P6.13 HDFS PARQUET OUTPUT")
    print("=" * 80)

    telemetry_raw = create_kafka_stream(
        spark,
        "ambulance-telemetry",
    )

    emergency_raw = create_kafka_stream(
        spark,
        "emergency-events",
    )

    dispatch_raw = create_kafka_stream(
        spark,
        "dispatch-events",
    )

    hospital_raw = create_kafka_stream(
        spark,
        "hospital-capacity",
    )

    telemetry_parsed = parse_kafka_json(
        telemetry_raw,
        TelemetryEventSchema,
    )

    emergency_parsed = parse_kafka_json(
        emergency_raw,
        EmergencyEventSchema,
    )

    dispatch_parsed = parse_kafka_json(
        dispatch_raw,
        DispatchEventSchema,
    )

    hospital_parsed = parse_kafka_json(
        hospital_raw,
        HospitalCapacityEventSchema,
    )

    telemetry_processed = process_telemetry_stream(
        telemetry_parsed
    )

    emergency_processed = process_emergency_stream(
        emergency_parsed
    )

    dispatch_processed = process_dispatch_stream(
        dispatch_parsed
    )

    hospital_processed = process_hospital_stream(
        hospital_parsed
    )

    telemetry_query = (
        telemetry_processed
        .writeStream
        .foreachBatch(validate_telemetry_batch)
        .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint-p613-telemetry",
        )
        .start()
    )

    emergency_query = (
        emergency_processed
        .writeStream
        .foreachBatch(validate_emergency_batch)
        .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint-p613-emergency",
        )
        .start()
    )

    dispatch_query = (
        dispatch_processed
        .writeStream
        .foreachBatch(validate_dispatch_batch)
        .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint-p613-dispatch",
        )
        .start()
    )

    hospital_query = (
        hospital_processed
        .writeStream
        .foreachBatch(validate_hospital_batch)
        .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint-p613-hospital",
        )
        .start()
    )

    print()
    print("=" * 80)
    print("P6.13 STREAMING PIPELINES ARE RUNNING")
    print("=" * 80)

    print()
    print("Waiting for Kafka records...")
    print("Press Ctrl+C to stop.")

    try:
        telemetry_query.awaitTermination()
    except KeyboardInterrupt:
        print()
        print("Stopping P6.13 streaming pipelines...")
    finally:
        telemetry_query.stop()
        emergency_query.stop()
        dispatch_query.stop()
        hospital_query.stop()

        print()
        print("P6.13 streaming pipelines stopped.")

    print()
    print("=" * 80)
    print("READING PARQUET DATA BACK FROM HDFS")
    print("=" * 80)

    validate_written_parquet(
        spark,
        OUTPUT_PATHS["telemetry"],
        "telemetry",
    )

    validate_written_parquet(
        spark,
        OUTPUT_PATHS["emergency"],
        "emergency",
    )

    validate_written_parquet(
        spark,
        OUTPUT_PATHS["dispatch"],
        "dispatch",
    )

    validate_written_parquet(
        spark,
        OUTPUT_PATHS["hospital"],
        "hospital",
    )

    spark.stop()

    print()
    print("=" * 80)
    print("P6.13 HDFS PARQUET OUTPUT VALIDATION PASSED")
    print("=" * 80)


if __name__ == "__main__":
    main()