from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    min,
    max,
    avg,
    unix_timestamp,
    abs,
)


# ============================================================
# Phase 7 - P7.6
# Historical Event Correlation
# ============================================================

APP_NAME = "AmbulanceHistoricalEventCorrelation"

HDFS_BASE = "hdfs://namenode:8020/data"

SOURCE_PATHS = {
    "ambulance_telemetry": f"{HDFS_BASE}/ambulance_telemetry",
    "emergency_events": f"{HDFS_BASE}/emergency_events",
    "dispatch_events": f"{HDFS_BASE}/dispatch_events",
}


def log(message: str) -> None:
    print(f"[P7.6] {message}", flush=True)


def main():

    log("Starting P7.6 Historical Event Correlation.")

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
        # Load source datasets
        # ----------------------------------------------------

        emergency = spark.read.parquet(
            SOURCE_PATHS["emergency_events"]
        )

        dispatch = spark.read.parquet(
            SOURCE_PATHS["dispatch_events"]
        )

        telemetry = spark.read.parquet(
            SOURCE_PATHS["ambulance_telemetry"]
        )

        log("Source datasets loaded.")

        # ----------------------------------------------------
        # Rename timestamps to make relationships explicit
        # ----------------------------------------------------

        emergency_prepared = emergency.select(
            "event_id",
            "event_timestamp",
            "incident_id",
            "incident_type",
            "severity",
            "latitude",
            "longitude",
            "zone_id",
            "status",
        ).withColumnRenamed(
            "event_timestamp",
            "emergency_timestamp"
        )

        dispatch_prepared = dispatch.select(
            "event_id",
            "event_timestamp",
            "incident_id",
            "ambulance_id",
            "event_type",
            "priority",
            "dispatch_center_id",
        ).withColumnRenamed(
            "event_timestamp",
            "dispatch_timestamp"
        )

        telemetry_prepared = telemetry.select(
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
        ).withColumnRenamed(
            "event_timestamp",
            "telemetry_timestamp"
        )

        # ====================================================
        # STEP 1
        # Emergency -> Dispatch
        #
        # Exact business key:
        #   incident_id
        #   event_timestamp
        # ====================================================

        log(
            "Correlating emergency observations "
            "with dispatch observations."
        )

        emergency_dispatch = (
            emergency_prepared.alias("e")
            .join(
                dispatch_prepared.alias("d"),
                (
                    (col("e.incident_id") == col("d.incident_id"))
                    &
                    (
                        col("e.emergency_timestamp")
                        == col("d.dispatch_timestamp")
                    )
                ),
                "inner",
            )
            .select(
                col("e.event_id")
                .alias("emergency_event_id"),
                col("e.emergency_timestamp"),
                col("e.incident_id"),
                col("e.incident_type"),
                col("e.severity"),
                col("e.latitude")
                .alias("incident_latitude"),
                col("e.longitude")
                .alias("incident_longitude"),
                col("e.zone_id"),
                col("e.status")
                .alias("emergency_status"),

                col("d.event_id")
                .alias("dispatch_event_id"),
                col("d.dispatch_timestamp"),
                col("d.ambulance_id"),
                col("d.event_type")
                .alias("dispatch_event_type"),
                col("d.priority"),
                col("d.dispatch_center_id"),
            )
            .withColumn(
                "emergency_dispatch_time_difference_seconds",
                abs(
                    unix_timestamp(
                        col("dispatch_timestamp")
                    )
                    -
                    unix_timestamp(
                        col("emergency_timestamp")
                    )
                )
            )
        )

        emergency_dispatch_count = (
            emergency_dispatch.count()
        )

        log(
            f"Emergency -> Dispatch correlated rows: "
            f"{emergency_dispatch_count}"
        )

        # ----------------------------------------------------
        # Validate exact one-to-one emergency-dispatch mapping
        # ----------------------------------------------------

        emergency_mapping_check = (
            emergency_dispatch
            .groupBy(
                "incident_id",
                "emergency_timestamp"
            )
            .agg(
                count("*").alias("matches")
            )
            .filter(
                col("matches") != 1
            )
            .count()
        )

        if emergency_mapping_check > 0:
            raise RuntimeError(
                "Emergency -> Dispatch correlation is not "
                "one-to-one at incident_id + timestamp."
            )

        log(
            "PASS | Emergency -> Dispatch mapping is "
            "one-to-one."
        )

        # ====================================================
        # STEP 2
        # Dispatch -> Telemetry
        #
        # Exact business key:
        #   ambulance_id
        #   event_timestamp
        # ====================================================

        log(
            "Correlating dispatch observations "
            "with telemetry observations."
        )

        correlated_events = (
            emergency_dispatch.alias("ed")
            .join(
                telemetry_prepared.alias("t"),
                (
                    (
                        col("ed.ambulance_id")
                        == col("t.ambulance_id")
                    )
                    &
                    (
                        col("ed.dispatch_timestamp")
                        == col("t.telemetry_timestamp")
                    )
                ),
                "inner",
            )
            .select(
                col("ed.emergency_event_id"),
                col("ed.emergency_timestamp"),
                col("ed.incident_id"),
                col("ed.incident_type"),
                col("ed.severity"),
                col("ed.incident_latitude"),
                col("ed.incident_longitude"),
                col("ed.zone_id"),
                col("ed.emergency_status"),

                col("ed.dispatch_event_id"),
                col("ed.dispatch_timestamp"),
                col("ed.ambulance_id"),
                col("ed.dispatch_event_type"),
                col("ed.priority"),
                col("ed.dispatch_center_id"),

                col("t.event_id")
                .alias("telemetry_event_id"),
                col("t.telemetry_timestamp"),
                col("t.latitude")
                .alias("ambulance_latitude"),
                col("t.longitude")
                .alias("ambulance_longitude"),
                col("t.speed_kmh"),
                col("t.heading"),
                col("t.fuel_level_pct"),
                col("t.engine_temperature_c"),
                col("t.battery_voltage"),
                col("t.status")
                .alias("ambulance_status"),
            )
            .withColumn(
                "dispatch_telemetry_time_difference_seconds",
                abs(
                    unix_timestamp(
                        col("telemetry_timestamp")
                    )
                    -
                    unix_timestamp(
                        col("dispatch_timestamp")
                    )
                )
            )
        )

        correlated_count = (
            correlated_events.count()
        )

        log(
            f"Final correlated rows: "
            f"{correlated_count}"
        )

        # ----------------------------------------------------
        # Validate dispatch -> telemetry mapping
        # ----------------------------------------------------

        telemetry_mapping_check = (
            correlated_events
            .groupBy(
                "incident_id",
                "dispatch_timestamp",
                "ambulance_id",
            )
            .agg(
                count("*").alias("matches")
            )
            .filter(
                col("matches") != 1
            )
            .count()
        )

        if telemetry_mapping_check > 0:
            raise RuntimeError(
                "Dispatch -> Telemetry correlation is not "
                "one-to-one at ambulance_id + timestamp."
            )

        log(
            "PASS | Dispatch -> Telemetry mapping is "
            "one-to-one."
        )

        # ====================================================
        # STEP 3
        # Unmatched record validation
        # ====================================================

        emergency_total = emergency.count()
        dispatch_total = dispatch.count()
        telemetry_total = telemetry.count()

        unmatched_emergency = (
            emergency_prepared.alias("e")
            .join(
                emergency_dispatch.select(
                    "incident_id",
                    "emergency_timestamp"
                ).distinct().alias("ed"),
                (
                    (col("e.incident_id") == col("ed.incident_id"))
                    &
                    (
                        col("e.emergency_timestamp")
                        == col("ed.emergency_timestamp")
                    )
                ),
                "left_anti",
            )
            .count()
        )

        unmatched_dispatch = (
            dispatch_prepared.alias("d")
            .join(
                emergency_dispatch.select(
                    "incident_id",
                    "dispatch_timestamp"
                ).distinct().alias("ed"),
                (
                    (col("d.incident_id") == col("ed.incident_id"))
                    &
                    (
                        col("d.dispatch_timestamp")
                        == col("ed.dispatch_timestamp")
                    )
                ),
                "left_anti",
            )
            .count()
        )

        unmatched_telemetry = (
            telemetry_prepared.alias("t")
            .join(
                correlated_events.select(
                    "ambulance_id",
                    "telemetry_timestamp"
                ).distinct().alias("c"),
                (
                    (
                        col("t.ambulance_id")
                        == col("c.ambulance_id")
                    )
                    &
                    (
                        col("t.telemetry_timestamp")
                        == col("c.telemetry_timestamp")
                    )
                ),
                "left_anti",
            )
            .count()
        )

        log(
            f"Unmatched emergency observations: "
            f"{unmatched_emergency}"
        )

        log(
            f"Unmatched dispatch observations: "
            f"{unmatched_dispatch}"
        )

        log(
            f"Unmatched telemetry observations: "
            f"{unmatched_telemetry}"
        )

        # ====================================================
        # STEP 4
        # Temporal validation
        # ====================================================

        emergency_dispatch_time_violations = (
            emergency_dispatch
            .filter(
                col(
                    "emergency_dispatch_time_difference_seconds"
                ) != 0
            )
            .count()
        )

        dispatch_telemetry_time_violations = (
            correlated_events
            .filter(
                col(
                    "dispatch_telemetry_time_difference_seconds"
                ) != 0
            )
            .count()
        )

        log(
            "Emergency -> Dispatch timestamp mismatches: "
            f"{emergency_dispatch_time_violations}"
        )

        log(
            "Dispatch -> Telemetry timestamp mismatches: "
            f"{dispatch_telemetry_time_violations}"
        )

        if emergency_dispatch_time_violations > 0:
            raise RuntimeError(
                "Emergency -> Dispatch exact timestamp "
                "relationship failed."
            )

        if dispatch_telemetry_time_violations > 0:
            raise RuntimeError(
                "Dispatch -> Telemetry exact timestamp "
                "relationship failed."
            )

        # ====================================================
        # STEP 5
        # Validate final cardinality
        # ====================================================

        if correlated_count != emergency_total:
            raise RuntimeError(
                "Final correlation changed the expected "
                "emergency observation cardinality."
            )

        if correlated_count != dispatch_total:
            raise RuntimeError(
                "Final correlation changed the expected "
                "dispatch observation cardinality."
            )

        log(
            "PASS | Final correlation preserves "
            "80 historical emergency observations."
        )

        # ====================================================
        # STEP 6
        # Business entity coverage
        # ====================================================

        distinct_incidents = (
            correlated_events
            .select("incident_id")
            .distinct()
            .count()
        )

        distinct_ambulances = (
            correlated_events
            .select("ambulance_id")
            .distinct()
            .count()
        )

        log(
            f"Correlated logical incidents: "
            f"{distinct_incidents}"
        )

        log(
            f"Correlated ambulances: "
            f"{distinct_ambulances}"
        )

        # ====================================================
        # STEP 7
        # Display sample
        # ====================================================

        log("")
        log("CORRELATED EVENT SAMPLE")
        log("=" * 70)

        correlated_events.select(
            "incident_id",
            "emergency_timestamp",
            "ambulance_id",
            "dispatch_timestamp",
            "telemetry_timestamp",
            "severity",
            "priority",
            "speed_kmh",
            "fuel_level_pct",
            "ambulance_status",
        ).orderBy(
            "incident_id",
            "emergency_timestamp"
        ).show(
            20,
            truncate=False
        )

        # ====================================================
        # STEP 8
        # Final summary
        # ====================================================

        log("")
        log("=" * 70)
        log("P7.6 CORRELATION VALIDATION SUMMARY")
        log("=" * 70)

        log(
            f"Emergency source rows: {emergency_total}"
        )

        log(
            f"Dispatch source rows: {dispatch_total}"
        )

        log(
            f"Telemetry source rows: {telemetry_total}"
        )

        log(
            f"Emergency -> Dispatch rows: "
            f"{emergency_dispatch_count}"
        )

        log(
            f"Final correlated rows: "
            f"{correlated_count}"
        )

        log(
            f"Unmatched emergency: "
            f"{unmatched_emergency}"
        )

        log(
            f"Unmatched dispatch: "
            f"{unmatched_dispatch}"
        )

        log(
            f"Unmatched telemetry observations: "
            f"{unmatched_telemetry}"
        )

        log(
            "Correlation rule: "
            "incident_id + exact event_timestamp "
            "for Emergency -> Dispatch; "
            "ambulance_id + exact event_timestamp "
            "for Dispatch -> Telemetry."
        )

        log(
            "No correlation output has been written "
            "to HDFS yet."
        )

        log(
            "P7.6 Historical Event Correlation "
            "completed successfully."
        )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()