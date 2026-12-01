from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    min,
    max,
    sum as spark_sum,
    when,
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
# Phase 7 - P7.4
# Historical Data Quality Framework
# ============================================================

APP_NAME = "AmbulanceHistoricalDataQuality"

HDFS_BASE = "hdfs://namenode:8020/data"

SOURCE_PATHS = {
    "ambulance_telemetry": f"{HDFS_BASE}/ambulance_telemetry",
    "emergency_events": f"{HDFS_BASE}/emergency_events",
    "dispatch_events": f"{HDFS_BASE}/dispatch_events",
    "hospital_capacity": f"{HDFS_BASE}/hospital_capacity",
}


# ============================================================
# Expected categorical domains
# ============================================================

EXPECTED_VALUES = {
    "ambulance_status": {
        "AVAILABLE",
        "DISPATCHED",
        "EN_ROUTE_TO_SCENE",
        "ARRIVED_AT_SCENE",
        "PATIENT_ONBOARD",
        "EN_ROUTE_TO_HOSPITAL",
        "AT_HOSPITAL",
        "RETURNING",
        "OUT_OF_SERVICE",
    },
    "incident_type": {
        "CARDIAC_EMERGENCY",
        "FIRE_INJURY",
        "INDUSTRIAL_ACCIDENT",
        "MEDICAL_EMERGENCY",
        "OTHER",
        "TRAFFIC_ACCIDENT",
    },
    "severity": {
        "LOW",
        "MEDIUM",
        "HIGH",
        "CRITICAL",
    },
    "emergency_status": {
        "REPORTED",
        "DISPATCHED",
        "IN_PROGRESS",
        "RESOLVED",
        "CANCELLED",
    },
    "dispatch_event_type": {
        "DISPATCHED",
        "ACCEPTED",
        "ARRIVED",
        "COMPLETED",
        "CANCELLED",
    },
    "priority": {
        "LOW",
        "MEDIUM",
        "HIGH",
        "CRITICAL",
    },
    "hospital_status": {
        "NORMAL",
        "BUSY",
        "HIGH_LOAD",
        "CRITICAL",
    },
}


# ============================================================
# Logging
# ============================================================

def log(message: str) -> None:
    print(f"[P7.4] {message}", flush=True)


# ============================================================
# Generic helpers
# ============================================================

def violation_count(df, condition):
    """
    Count rows violating a supplied condition.
    """
    return (
        df.filter(condition)
        .count()
    )


def null_count(df, column_name):
    return (
        df.filter(
            col(column_name).isNull()
        )
        .count()
    )


def categorical_violation_count(
    df,
    column_name,
    allowed_values,
):
    return (
        df.filter(
            col(column_name).isNull()
            | (~col(column_name).isin(*allowed_values))
        )
        .count()
    )


# ============================================================
# Exact duplicate analysis
# ============================================================

def exact_duplicate_analysis(df):
    total_rows = df.count()

    distinct_rows = df.dropDuplicates().count()

    exact_duplicate_rows = (
        total_rows - distinct_rows
    )

    return total_rows, exact_duplicate_rows


# ============================================================
# Repeated event ID analysis
# ============================================================

def repeated_event_id_analysis(df):

    event_id_counts = (
        df.groupBy("event_id")
        .count()
    )

    repeated_ids = (
        event_id_counts
        .filter(col("count") > 1)
        .count()
    )

    repeated_rows = (
        event_id_counts
        .filter(col("count") > 1)
        .select(
            spark_sum("count").alias("rows")
        )
        .collect()[0]["rows"]
    )

    if repeated_rows is None:
        repeated_rows = 0

    return repeated_ids, repeated_rows


# ============================================================
# Null checks
# ============================================================

def run_null_checks(dataset_name, df):

    violations = {}

    for field in df.schema.fields:

        violations[field.name] = null_count(
            df,
            field.name
        )

    total_violations = sum(
        violations.values()
    )

    log(
        f"{dataset_name} | NULL CHECK | "
        f"violations={total_violations}"
    )

    return violations


# ============================================================
# Telemetry quality checks
# ============================================================

def validate_telemetry(df):

    results = {}

    results["latitude"] = violation_count(
        df,
        (col("latitude") < -90)
        | (col("latitude") > 90)
    )

    results["longitude"] = violation_count(
        df,
        (col("longitude") < -180)
        | (col("longitude") > 180)
    )

    results["speed_kmh"] = violation_count(
        df,
        (col("speed_kmh") < 0)
        | (col("speed_kmh") > 300)
    )

    results["heading"] = violation_count(
        df,
        (col("heading") < 0)
        | (col("heading") > 360)
    )

    results["fuel_level_pct"] = violation_count(
        df,
        (col("fuel_level_pct") < 0)
        | (col("fuel_level_pct") > 100)
    )

    results["engine_temperature_c"] = violation_count(
        df,
        (col("engine_temperature_c") < -50)
        | (col("engine_temperature_c") > 200)
    )

    results["battery_voltage"] = violation_count(
        df,
        (col("battery_voltage") < 0)
        | (col("battery_voltage") > 24)
    )

    results["status"] = categorical_violation_count(
        df,
        "status",
        EXPECTED_VALUES["ambulance_status"]
    )

    return results


# ============================================================
# Emergency quality checks
# ============================================================

def validate_emergency(df):

    results = {}

    results["latitude"] = violation_count(
        df,
        (col("latitude") < -90)
        | (col("latitude") > 90)
    )

    results["longitude"] = violation_count(
        df,
        (col("longitude") < -180)
        | (col("longitude") > 180)
    )

    results["incident_type"] = categorical_violation_count(
        df,
        "incident_type",
        EXPECTED_VALUES["incident_type"]
    )

    results["severity"] = categorical_violation_count(
        df,
        "severity",
        EXPECTED_VALUES["severity"]
    )

    results["status"] = categorical_violation_count(
        df,
        "status",
        EXPECTED_VALUES["emergency_status"]
    )

    return results


# ============================================================
# Dispatch quality checks
# ============================================================

def validate_dispatch(df):

    results = {}

    results["event_type"] = categorical_violation_count(
        df,
        "event_type",
        EXPECTED_VALUES["dispatch_event_type"]
    )

    results["priority"] = categorical_violation_count(
        df,
        "priority",
        EXPECTED_VALUES["priority"]
    )

    return results


# ============================================================
# Hospital quality checks
# ============================================================

def validate_hospital(df):

    results = {}

    results["emergency_beds_total"] = violation_count(
        df,
        col("emergency_beds_total") < 0
    )

    results["emergency_beds_available"] = violation_count(
        df,
        col("emergency_beds_available") < 0
    )

    results["icu_beds_total"] = violation_count(
        df,
        col("icu_beds_total") < 0
    )

    results["icu_beds_available"] = violation_count(
        df,
        col("icu_beds_available") < 0
    )

    results["emergency_available_gt_total"] = violation_count(
        df,
        col("emergency_beds_available")
        > col("emergency_beds_total")
    )

    results["icu_available_gt_total"] = violation_count(
        df,
        col("icu_beds_available")
        > col("icu_beds_total")
    )

    results["status"] = categorical_violation_count(
        df,
        "status",
        EXPECTED_VALUES["hospital_status"]
    )

    return results


# ============================================================
# Timestamp checks
# ============================================================

def validate_timestamps(df):

    null_timestamps = null_count(
        df,
        "event_timestamp"
    )

    invalid_date_relationship = violation_count(
        df,
        col("event_date")
        != col("event_timestamp").cast("date")
    )

    return {
        "event_timestamp_null": null_timestamps,
        "event_date_mismatch": invalid_date_relationship,
    }


# ============================================================
# Dataset-level validation
# ============================================================

def validate_dataset(
    dataset_name,
    df,
    business_validation_function,
):

    log("")
    log("=" * 70)
    log(f"DATASET: {dataset_name}")
    log("=" * 70)

    total_rows = df.count()

    log(f"Total rows: {total_rows}")

    # --------------------------------------------------------
    # Null checks
    # --------------------------------------------------------

    null_results = run_null_checks(
        dataset_name,
        df
    )

    total_null_violations = sum(
        null_results.values()
    )

    # --------------------------------------------------------
    # Timestamp checks
    # --------------------------------------------------------

    timestamp_results = validate_timestamps(df)

    timestamp_violations = sum(
        timestamp_results.values()
    )

    log(
        f"{dataset_name} | TIMESTAMP CHECK | "
        f"violations={timestamp_violations}"
    )

    # --------------------------------------------------------
    # Business/range/categorical checks
    # --------------------------------------------------------

    business_results = business_validation_function(
        df
    )

    total_business_violations = sum(
        business_results.values()
    )

    for rule, violations in business_results.items():

        log(
            f"{dataset_name} | "
            f"RULE={rule} | "
            f"violations={violations}"
        )

    # --------------------------------------------------------
    # Exact duplicate analysis
    # --------------------------------------------------------

    _, exact_duplicate_rows = (
        exact_duplicate_analysis(df)
    )

    log(
        f"{dataset_name} | EXACT DUPLICATE CHECK | "
        f"duplicate_rows={exact_duplicate_rows}"
    )

    # --------------------------------------------------------
    # Repeated event ID analysis
    # --------------------------------------------------------

    repeated_ids, repeated_rows = (
        repeated_event_id_analysis(df)
    )

    log(
        f"{dataset_name} | REPEATED EVENT_ID ANALYSIS | "
        f"repeated_ids={repeated_ids} | "
        f"rows_with_repeated_ids={repeated_rows}"
    )

    # --------------------------------------------------------
    # Final dataset result
    # --------------------------------------------------------

    total_dq_violations = (
        total_null_violations
        + timestamp_violations
        + total_business_violations
        + exact_duplicate_rows
    )

    if total_dq_violations == 0:

        status = "PASS"

    else:

        status = "REVIEW"

    log(
        f"{dataset_name} | "
        f"DQ STATUS={status} | "
        f"total_violations={total_dq_violations}"
    )

    return {
        "dataset": dataset_name,
        "rows": total_rows,
        "null_violations": total_null_violations,
        "timestamp_violations": timestamp_violations,
        "business_violations": total_business_violations,
        "exact_duplicate_rows": exact_duplicate_rows,
        "repeated_event_ids": repeated_ids,
        "rows_with_repeated_event_ids": repeated_rows,
        "dq_status": status,
    }


# ============================================================
# Main
# ============================================================

def main():

    log("Starting P7.4 Historical Data Quality Framework.")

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

        datasets = {}

        # ----------------------------------------------------
        # Load source datasets
        # ----------------------------------------------------

        for dataset_name, path in SOURCE_PATHS.items():

            log(
                f"Loading source dataset: "
                f"{dataset_name}"
            )

            datasets[dataset_name] = (
                spark.read.parquet(path)
            )

        log("All four source datasets loaded.")

        # ----------------------------------------------------
        # Execute DQ checks
        # ----------------------------------------------------

        results = []

        results.append(
            validate_dataset(
                "ambulance_telemetry",
                datasets["ambulance_telemetry"],
                validate_telemetry,
            )
        )

        results.append(
            validate_dataset(
                "emergency_events",
                datasets["emergency_events"],
                validate_emergency,
            )
        )

        results.append(
            validate_dataset(
                "dispatch_events",
                datasets["dispatch_events"],
                validate_dispatch,
            )
        )

        results.append(
            validate_dataset(
                "hospital_capacity",
                datasets["hospital_capacity"],
                validate_hospital,
            )
        )

        # ----------------------------------------------------
        # Final DQ summary
        # ----------------------------------------------------

        log("")
        log("=" * 70)
        log("P7.4 DATA QUALITY SUMMARY")
        log("=" * 70)

        total_rows = 0
        total_violations = 0

        for result in results:

            total_rows += result["rows"]

            dataset_violations = (
                result["null_violations"]
                + result["timestamp_violations"]
                + result["business_violations"]
                + result["exact_duplicate_rows"]
            )

            total_violations += dataset_violations

            log(
                f"{result['dataset']} | "
                f"rows={result['rows']} | "
                f"nulls={result['null_violations']} | "
                f"timestamp={result['timestamp_violations']} | "
                f"business={result['business_violations']} | "
                f"exact_duplicates={result['exact_duplicate_rows']} | "
                f"repeated_event_ids={result['repeated_event_ids']} | "
                f"STATUS={result['dq_status']}"
            )

        log("")
        log(f"Total rows assessed: {total_rows}")
        log(f"Total DQ violations: {total_violations}")

        # ----------------------------------------------------
        # Important interpretation
        # ----------------------------------------------------

        log("")
        log(
            "NOTE: Repeated event_id values are reported "
            "separately and are NOT treated as automatic "
            "duplicates."
        )

        log(
            "No records were deleted or modified by P7.4."
        )

        # ----------------------------------------------------
        # Overall gate
        # ----------------------------------------------------

        if total_violations == 0:

            log("")
            log(
                "P7.4 DATA QUALITY VALIDATION "
                "COMPLETED SUCCESSFULLY."
            )

        else:

            log("")
            log(
                "P7.4 DATA QUALITY VALIDATION "
                "COMPLETED WITH REVIEW ITEMS."
            )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()