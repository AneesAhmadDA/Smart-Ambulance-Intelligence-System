from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    hour,
    minute,
    dayofweek,
    dayofmonth,
    month,
    year,
    when,
    round,
    lit,
)


# ============================================================
# Phase 7 - P7.5
# Historical Data Transformations
# ============================================================

APP_NAME = "AmbulanceHistoricalTransformations"

HDFS_BASE = "hdfs://namenode:8020/data"

SOURCE_PATHS = {
    "ambulance_telemetry": f"{HDFS_BASE}/ambulance_telemetry",
    "emergency_events": f"{HDFS_BASE}/emergency_events",
    "dispatch_events": f"{HDFS_BASE}/dispatch_events",
    "hospital_capacity": f"{HDFS_BASE}/hospital_capacity",
}


# ============================================================
# Logging
# ============================================================

def log(message: str) -> None:
    print(f"[P7.5] {message}", flush=True)


# ============================================================
# Telemetry Transformation
# ============================================================

def transform_telemetry(df: DataFrame) -> DataFrame:

    transformed = (
        df
        .withColumn(
            "event_year",
            year(col("event_timestamp"))
        )
        .withColumn(
            "event_month",
            month(col("event_timestamp"))
        )
        .withColumn(
            "event_day",
            dayofmonth(col("event_timestamp"))
        )
        .withColumn(
            "event_hour",
            hour(col("event_timestamp"))
        )
        .withColumn(
            "event_minute",
            minute(col("event_timestamp"))
        )
        .withColumn(
            "day_of_week",
            dayofweek(col("event_timestamp"))
        )
        .withColumn(
            "speed_band",
            when(col("speed_kmh") == 0, "STATIONARY")
            .when(col("speed_kmh") <= 30, "LOW")
            .when(col("speed_kmh") <= 60, "MEDIUM")
            .otherwise("HIGH")
        )
        .withColumn(
            "fuel_band",
            when(col("fuel_level_pct") < 25, "LOW")
            .when(col("fuel_level_pct") < 50, "MEDIUM")
            .when(col("fuel_level_pct") < 75, "HIGH")
            .otherwise("VERY_HIGH")
        )
        .withColumn(
            "engine_temperature_band",
            when(col("engine_temperature_c") < 80, "NORMAL")
            .when(col("engine_temperature_c") < 95, "ELEVATED")
            .otherwise("HIGH")
        )
        .withColumn(
            "battery_voltage_band",
            when(col("battery_voltage") < 12.0, "LOW")
            .when(col("battery_voltage") <= 14.5, "NORMAL")
            .otherwise("HIGH")
        )
    )

    return transformed


# ============================================================
# Emergency Transformation
# ============================================================

def transform_emergency(df: DataFrame) -> DataFrame:

    transformed = (
        df
        .withColumn(
            "event_year",
            year(col("event_timestamp"))
        )
        .withColumn(
            "event_month",
            month(col("event_timestamp"))
        )
        .withColumn(
            "event_day",
            dayofmonth(col("event_timestamp"))
        )
        .withColumn(
            "event_hour",
            hour(col("event_timestamp"))
        )
        .withColumn(
            "event_minute",
            minute(col("event_timestamp"))
        )
        .withColumn(
            "day_of_week",
            dayofweek(col("event_timestamp"))
        )
        .withColumn(
            "severity_rank",
            when(col("severity") == "LOW", 1)
            .when(col("severity") == "MEDIUM", 2)
            .when(col("severity") == "HIGH", 3)
            .when(col("severity") == "CRITICAL", 4)
        )
        .withColumn(
            "incident_category",
            when(
                col("incident_type") == "CARDIAC_EMERGENCY",
                "MEDICAL"
            )
            .when(
                col("incident_type") == "MEDICAL_EMERGENCY",
                "MEDICAL"
            )
            .when(
                col("incident_type") == "TRAFFIC_ACCIDENT",
                "ACCIDENT"
            )
            .when(
                col("incident_type") == "INDUSTRIAL_ACCIDENT",
                "ACCIDENT"
            )
            .when(
                col("incident_type") == "FIRE_INJURY",
                "FIRE"
            )
            .otherwise("OTHER")
        )
    )

    return transformed


# ============================================================
# Dispatch Transformation
# ============================================================

def transform_dispatch(df: DataFrame) -> DataFrame:

    transformed = (
        df
        .withColumn(
            "event_year",
            year(col("event_timestamp"))
        )
        .withColumn(
            "event_month",
            month(col("event_timestamp"))
        )
        .withColumn(
            "event_day",
            dayofmonth(col("event_timestamp"))
        )
        .withColumn(
            "event_hour",
            hour(col("event_timestamp"))
        )
        .withColumn(
            "event_minute",
            minute(col("event_timestamp"))
        )
        .withColumn(
            "day_of_week",
            dayofweek(col("event_timestamp"))
        )
        .withColumn(
            "priority_rank",
            when(col("priority") == "LOW", 1)
            .when(col("priority") == "MEDIUM", 2)
            .when(col("priority") == "HIGH", 3)
            .when(col("priority") == "CRITICAL", 4)
        )
    )

    return transformed


# ============================================================
# Hospital Transformation
# ============================================================

def transform_hospital(df: DataFrame) -> DataFrame:

    transformed = (
        df
        .withColumn(
            "event_year",
            year(col("event_timestamp"))
        )
        .withColumn(
            "event_month",
            month(col("event_timestamp"))
        )
        .withColumn(
            "event_day",
            dayofmonth(col("event_timestamp"))
        )
        .withColumn(
            "event_hour",
            hour(col("event_timestamp"))
        )
        .withColumn(
            "event_minute",
            minute(col("event_timestamp"))
        )
        .withColumn(
            "day_of_week",
            dayofweek(col("event_timestamp"))
        )
        .withColumn(
            "emergency_beds_occupied",
            col("emergency_beds_total")
            - col("emergency_beds_available")
        )
        .withColumn(
            "icu_beds_occupied",
            col("icu_beds_total")
            - col("icu_beds_available")
        )
        .withColumn(
            "emergency_bed_utilization_pct",
            round(
                when(
                    col("emergency_beds_total") > 0,
                    (
                        col("emergency_beds_occupied")
                        / col("emergency_beds_total")
                    ) * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "icu_bed_utilization_pct",
            round(
                when(
                    col("icu_beds_total") > 0,
                    (
                        col("icu_beds_occupied")
                        / col("icu_beds_total")
                    ) * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "emergency_bed_availability_pct",
            round(
                when(
                    col("emergency_beds_total") > 0,
                    (
                        col("emergency_beds_available")
                        / col("emergency_beds_total")
                    ) * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "icu_bed_availability_pct",
            round(
                when(
                    col("icu_beds_total") > 0,
                    (
                        col("icu_beds_available")
                        / col("icu_beds_total")
                    ) * 100
                ).otherwise(0),
                2
            )
        )
    )

    return transformed


# ============================================================
# Transformation Validation
# ============================================================

def validate_transformation(
    dataset_name: str,
    source_df: DataFrame,
    transformed_df: DataFrame,
    required_columns: list,
) -> None:

    source_count = source_df.count()
    transformed_count = transformed_df.count()

    log(
        f"{dataset_name} | "
        f"source_rows={source_count} | "
        f"transformed_rows={transformed_count}"
    )

    if source_count != transformed_count:
        raise RuntimeError(
            f"{dataset_name}: transformation changed "
            f"row count from {source_count} "
            f"to {transformed_count}."
        )

    missing_columns = [
        column_name
        for column_name in required_columns
        if column_name not in transformed_df.columns
    ]

    if missing_columns:
        raise RuntimeError(
            f"{dataset_name}: missing transformed columns: "
            f"{missing_columns}"
        )

    log(
        f"PASS | {dataset_name} | "
        f"row count preserved | "
        f"required transformed columns present"
    )


# ============================================================
# Main
# ============================================================

def main():

    log("Starting P7.5 Historical Transformations.")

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

        # ----------------------------------------------------
        # Load validated P7.4 sources
        # ----------------------------------------------------

        telemetry = spark.read.parquet(
            SOURCE_PATHS["ambulance_telemetry"]
        )

        emergency = spark.read.parquet(
            SOURCE_PATHS["emergency_events"]
        )

        dispatch = spark.read.parquet(
            SOURCE_PATHS["dispatch_events"]
        )

        hospital = spark.read.parquet(
            SOURCE_PATHS["hospital_capacity"]
        )

        log("All validated source datasets loaded.")

        # ----------------------------------------------------
        # Apply transformations
        # ----------------------------------------------------

        telemetry_transformed = transform_telemetry(
            telemetry
        )

        emergency_transformed = transform_emergency(
            emergency
        )

        dispatch_transformed = transform_dispatch(
            dispatch
        )

        hospital_transformed = transform_hospital(
            hospital
        )

        log("All four transformation pipelines executed.")

        # ----------------------------------------------------
        # Validate transformations
        # ----------------------------------------------------

        validate_transformation(
            "ambulance_telemetry",
            telemetry,
            telemetry_transformed,
            [
                "event_year",
                "event_month",
                "event_day",
                "event_hour",
                "event_minute",
                "day_of_week",
                "speed_band",
                "fuel_band",
                "engine_temperature_band",
                "battery_voltage_band",
            ],
        )

        validate_transformation(
            "emergency_events",
            emergency,
            emergency_transformed,
            [
                "event_year",
                "event_month",
                "event_day",
                "event_hour",
                "event_minute",
                "day_of_week",
                "severity_rank",
                "incident_category",
            ],
        )

        validate_transformation(
            "dispatch_events",
            dispatch,
            dispatch_transformed,
            [
                "event_year",
                "event_month",
                "event_day",
                "event_hour",
                "event_minute",
                "day_of_week",
                "priority_rank",
            ],
        )

        validate_transformation(
            "hospital_capacity",
            hospital,
            hospital_transformed,
            [
                "event_year",
                "event_month",
                "event_day",
                "event_hour",
                "event_minute",
                "day_of_week",
                "emergency_beds_occupied",
                "icu_beds_occupied",
                "emergency_bed_utilization_pct",
                "icu_bed_utilization_pct",
                "emergency_bed_availability_pct",
                "icu_bed_availability_pct",
            ],
        )

        # ----------------------------------------------------
        # Transformation-specific validations
        # ----------------------------------------------------

        telemetry_invalid = (
            telemetry_transformed
            .filter(
                col("speed_band").isNull()
                | col("fuel_band").isNull()
                | col("engine_temperature_band").isNull()
                | col("battery_voltage_band").isNull()
            )
            .count()
        )

        if telemetry_invalid > 0:
            raise RuntimeError(
                f"Telemetry transformation produced "
                f"{telemetry_invalid} invalid classification rows."
            )

        emergency_invalid = (
            emergency_transformed
            .filter(
                col("severity_rank").isNull()
                | col("incident_category").isNull()
            )
            .count()
        )

        if emergency_invalid > 0:
            raise RuntimeError(
                f"Emergency transformation produced "
                f"{emergency_invalid} invalid classification rows."
            )

        dispatch_invalid = (
            dispatch_transformed
            .filter(
                col("priority_rank").isNull()
            )
            .count()
        )

        if dispatch_invalid > 0:
            raise RuntimeError(
                f"Dispatch transformation produced "
                f"{dispatch_invalid} invalid priority rows."
            )

        hospital_invalid = (
            hospital_transformed
            .filter(
                (col("emergency_bed_utilization_pct") < 0)
                | (col("emergency_bed_utilization_pct") > 100)
                | (col("icu_bed_utilization_pct") < 0)
                | (col("icu_bed_utilization_pct") > 100)
                | (col("emergency_bed_availability_pct") < 0)
                | (col("emergency_bed_availability_pct") > 100)
                | (col("icu_bed_availability_pct") < 0)
                | (col("icu_bed_availability_pct") > 100)
            )
            .count()
        )

        if hospital_invalid > 0:
            raise RuntimeError(
                f"Hospital transformation produced "
                f"{hospital_invalid} invalid percentage rows."
            )

        log(
            "PASS | Transformation-specific "
            "validation completed."
        )

        # ----------------------------------------------------
        # Display analytical samples
        # ----------------------------------------------------

        log("Telemetry transformation sample:")

        telemetry_transformed.select(
            "ambulance_id",
            "event_timestamp",
            "speed_kmh",
            "speed_band",
            "fuel_level_pct",
            "fuel_band",
        ).show(5, truncate=False)

        log("Emergency transformation sample:")

        emergency_transformed.select(
            "incident_id",
            "incident_type",
            "incident_category",
            "severity",
            "severity_rank",
        ).show(5, truncate=False)

        log("Dispatch transformation sample:")

        dispatch_transformed.select(
            "incident_id",
            "ambulance_id",
            "priority",
            "priority_rank",
        ).show(5, truncate=False)

        log("Hospital transformation sample:")

        hospital_transformed.select(
            "hospital_id",
            "emergency_beds_total",
            "emergency_beds_available",
            "emergency_beds_occupied",
            "emergency_bed_utilization_pct",
            "icu_bed_utilization_pct",
        ).show(5, truncate=False)

        # ----------------------------------------------------
        # Important architectural statement
        # ----------------------------------------------------

        log(
            "No transformed data has been written to HDFS."
        )

        log(
            "Phase 6 source datasets remain untouched."
        )

        log(
            "P7.5 Historical Transformations "
            "completed successfully."
        )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()