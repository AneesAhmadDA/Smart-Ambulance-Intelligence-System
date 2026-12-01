from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    min,
    max,
    countDistinct,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType,
    DateType,
)


# ============================================================
# Phase 7 - P7.3
# Historical Data Loading
# ============================================================

APP_NAME = "AmbulanceHistoricalDataLoader"

HDFS_BASE = "hdfs://namenode:8020/data"

SOURCE_PATHS = {
    "ambulance_telemetry": f"{HDFS_BASE}/ambulance_telemetry",
    "emergency_events": f"{HDFS_BASE}/emergency_events",
    "dispatch_events": f"{HDFS_BASE}/dispatch_events",
    "hospital_capacity": f"{HDFS_BASE}/hospital_capacity",
}


# ------------------------------------------------------------
# Expected business schemas
# ------------------------------------------------------------

TELEMETRY_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("ambulance_id", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("heading", DoubleType(), True),
    StructField("fuel_level_pct", DoubleType(), True),
    StructField("engine_temperature_c", DoubleType(), True),
    StructField("battery_voltage", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("event_date", DateType(), True),
])

EMERGENCY_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("incident_id", StringType(), True),
    StructField("incident_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("zone_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("event_date", DateType(), True),
])

DISPATCH_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("incident_id", StringType(), True),
    StructField("ambulance_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("priority", StringType(), True),
    StructField("dispatch_center_id", StringType(), True),
    StructField("event_date", DateType(), True),
])

HOSPITAL_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("hospital_id", StringType(), True),
    StructField("emergency_beds_total", IntegerType(), True),
    StructField("emergency_beds_available", IntegerType(), True),
    StructField("icu_beds_total", IntegerType(), True),
    StructField("icu_beds_available", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("event_date", DateType(), True),
])


EXPECTED_SCHEMAS = {
    "ambulance_telemetry": TELEMETRY_SCHEMA,
    "emergency_events": EMERGENCY_SCHEMA,
    "dispatch_events": DISPATCH_SCHEMA,
    "hospital_capacity": HOSPITAL_SCHEMA,
}


# ------------------------------------------------------------
# Logging
# ------------------------------------------------------------

def log(message: str) -> None:
    print(f"[P7.3] {message}", flush=True)


# ------------------------------------------------------------
# Schema validation
# ------------------------------------------------------------

def validate_schema(dataset_name, df):
    expected_schema = EXPECTED_SCHEMAS[dataset_name]

    expected_fields = {
        field.name: field.dataType.simpleString()
        for field in expected_schema.fields
    }

    actual_fields = {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }

    expected_business_columns = set(expected_fields.keys())
    actual_columns = set(actual_fields.keys())

    missing_columns = expected_business_columns - actual_columns

    if missing_columns:
        raise RuntimeError(
            f"{dataset_name}: missing expected columns: "
            f"{sorted(missing_columns)}"
        )

    type_mismatches = {}

    for column_name in expected_business_columns:
        expected_type = expected_fields[column_name]
        actual_type = actual_fields[column_name]

        if expected_type != actual_type:
            type_mismatches[column_name] = {
                "expected": expected_type,
                "actual": actual_type,
            }

    if type_mismatches:
        raise RuntimeError(
            f"{dataset_name}: schema type mismatches: "
            f"{type_mismatches}"
        )

    technical_columns = actual_columns - expected_business_columns

    log(
        f"PASS | {dataset_name} | "
        f"business schema validated | "
        f"technical columns={sorted(technical_columns)}"
    )


# ------------------------------------------------------------
# Dataset loading
# ------------------------------------------------------------

def load_dataset(spark, dataset_name):
    path = SOURCE_PATHS[dataset_name]

    log(f"Loading {dataset_name}")
    log(f"Source: {path}")

    df = spark.read.parquet(path)

    validate_schema(dataset_name, df)

    return df


# ------------------------------------------------------------
# Dataset validation
# ------------------------------------------------------------

def validate_dataset(dataset_name, df):

    row_count = df.count()

    if row_count == 0:
        raise RuntimeError(
            f"{dataset_name}: dataset contains zero rows."
        )

    timestamp_stats = (
        df.select(
            min(col("event_timestamp")).alias("min_timestamp"),
            max(col("event_timestamp")).alias("max_timestamp"),
        )
        .collect()[0]
    )

    min_timestamp = timestamp_stats["min_timestamp"]
    max_timestamp = timestamp_stats["max_timestamp"]

    if min_timestamp is None or max_timestamp is None:
        raise RuntimeError(
            f"{dataset_name}: event_timestamp contains no usable values."
        )

    log(
        f"PASS | {dataset_name} | "
        f"rows={row_count} | "
        f"columns={len(df.columns)} | "
        f"min_event_timestamp={min_timestamp} | "
        f"max_event_timestamp={max_timestamp}"
    )

    return row_count


# ------------------------------------------------------------
# Business entity validation
# ------------------------------------------------------------

def validate_business_entities(dataset_name, df):

    if dataset_name == "ambulance_telemetry":

        entity_column = "ambulance_id"

    elif dataset_name == "emergency_events":

        entity_column = "incident_id"

    elif dataset_name == "dispatch_events":

        entity_column = "incident_id"

    elif dataset_name == "hospital_capacity":

        entity_column = "hospital_id"

    else:
        raise RuntimeError(
            f"Unknown dataset: {dataset_name}"
        )

    distinct_entities = (
        df.select(entity_column)
        .where(col(entity_column).isNotNull())
        .agg(
            countDistinct(entity_column)
            .alias("distinct_entities")
        )
        .collect()[0]["distinct_entities"]
    )

    if distinct_entities == 0:
        raise RuntimeError(
            f"{dataset_name}: no distinct business entities found."
        )

    log(
        f"PASS | {dataset_name} | "
        f"business_key={entity_column} | "
        f"distinct_entities={distinct_entities}"
    )

    return distinct_entities


# ------------------------------------------------------------
# Main
# ------------------------------------------------------------

def main():

    log("Starting P7.3 Historical Data Loading.")

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[4]")
        .config(
            "spark.hadoop.fs.defaultFS",
            "hdfs://namenode:8020"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        log(f"Spark version: {spark.version}")

        default_fs = (
            spark.sparkContext
            ._jsc
            .hadoopConfiguration()
            .get("fs.defaultFS")
        )

        if default_fs != "hdfs://namenode:8020":
            raise RuntimeError(
                f"Unexpected filesystem: {default_fs}"
            )

        log(
            f"PASS | HDFS filesystem | "
            f"{default_fs}"
        )

        datasets = {}

        # ----------------------------------------------------
        # Load all four historical datasets
        # ----------------------------------------------------

        for dataset_name in SOURCE_PATHS:

            df = load_dataset(
                spark,
                dataset_name
            )

            datasets[dataset_name] = df

        log("All four historical datasets loaded into DataFrames.")

        # ----------------------------------------------------
        # Validate datasets
        # ----------------------------------------------------

        total_rows = 0

        for dataset_name, df in datasets.items():

            row_count = validate_dataset(
                dataset_name,
                df
            )

            validate_business_entities(
                dataset_name,
                df
            )

            total_rows += row_count

        # ----------------------------------------------------
        # Expected P7.1 test-state counts
        # ----------------------------------------------------

        expected_counts = {
            "ambulance_telemetry": 8000,
            "emergency_events": 80,
            "dispatch_events": 80,
            "hospital_capacity": 1600,
        }

        log("Validating current historical row counts.")

        for dataset_name, expected_count in expected_counts.items():

            actual_count = datasets[dataset_name].count()

            if actual_count != expected_count:

                raise RuntimeError(
                    f"{dataset_name}: expected "
                    f"{expected_count} rows based on P7.1 "
                    f"assessment, but found "
                    f"{actual_count}."
                )

            log(
                f"PASS | {dataset_name} | "
                f"expected_count={expected_count} | "
                f"actual_count={actual_count}"
            )

        log(
            f"PASS | Total historical rows | "
            f"{total_rows}"
        )

        # ----------------------------------------------------
        # Show schemas
        # ----------------------------------------------------

        log("Historical DataFrame schemas:")

        for dataset_name, df in datasets.items():

            log(
                f"Schema: {dataset_name}"
            )

            df.printSchema()

        # ----------------------------------------------------
        # Completion
        # ----------------------------------------------------

        log(
            "P7.3 Historical Data Loading "
            "completed successfully."
        )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()