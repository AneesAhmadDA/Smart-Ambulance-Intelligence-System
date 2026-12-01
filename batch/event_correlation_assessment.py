from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs,
    col,
    count,
    countDistinct,
    max,
    min,
    avg,
    datediff,
    unix_timestamp,
    row_number,
)
from pyspark.sql.window import Window


# ============================================================
# Phase 7 - P7.6
# Event Correlation Assessment
# ============================================================

APP_NAME = "AmbulanceEventCorrelationAssessment"

HDFS_BASE = "hdfs://namenode:8020/data"

SOURCE_PATHS = {
    "ambulance_telemetry": f"{HDFS_BASE}/ambulance_telemetry",
    "emergency_events": f"{HDFS_BASE}/emergency_events",
    "dispatch_events": f"{HDFS_BASE}/dispatch_events",
}


def log(message: str) -> None:
    print(f"[P7.6] {message}", flush=True)


def main():

    log("Starting P7.6 Event Correlation Assessment.")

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
        # Load required source datasets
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

        log("Emergency, dispatch and telemetry datasets loaded.")

        # ====================================================
        # 1. Emergency cardinality
        # ====================================================

        log("")
        log("=" * 70)
        log("1. EMERGENCY OBSERVATION CARDINALITY")
        log("=" * 70)

        emergency_cardinality = (
            emergency
            .groupBy("incident_id")
            .agg(
                count("*").alias("emergency_rows"),
                min("event_timestamp").alias(
                    "first_emergency_timestamp"
                ),
                max("event_timestamp").alias(
                    "last_emergency_timestamp"
                ),
            )
            .orderBy("incident_id")
        )

        emergency_cardinality.show(
            50,
            truncate=False
        )

        emergency_cardinality_stats = (
            emergency_cardinality
            .agg(
                min("emergency_rows").alias("min_rows"),
                max("emergency_rows").alias("max_rows"),
                avg("emergency_rows").alias("avg_rows"),
            )
            .collect()[0]
        )

        log(
            "Emergency observations per incident: "
            f"min={emergency_cardinality_stats['min_rows']}, "
            f"max={emergency_cardinality_stats['max_rows']}, "
            f"avg={emergency_cardinality_stats['avg_rows']}"
        )

        # ====================================================
        # 2. Dispatch cardinality
        # ====================================================

        log("")
        log("=" * 70)
        log("2. DISPATCH OBSERVATION CARDINALITY")
        log("=" * 70)

        dispatch_cardinality = (
            dispatch
            .groupBy("incident_id")
            .agg(
                count("*").alias("dispatch_rows"),
                countDistinct("ambulance_id").alias(
                    "distinct_ambulances"
                ),
                min("event_timestamp").alias(
                    "first_dispatch_timestamp"
                ),
                max("event_timestamp").alias(
                    "last_dispatch_timestamp"
                ),
            )
            .orderBy("incident_id")
        )

        dispatch_cardinality.show(
            50,
            truncate=False
        )

        dispatch_cardinality_stats = (
            dispatch_cardinality
            .agg(
                min("dispatch_rows").alias("min_rows"),
                max("dispatch_rows").alias("max_rows"),
                avg("dispatch_rows").alias("avg_rows"),
                min("distinct_ambulances").alias(
                    "min_ambulances"
                ),
                max("distinct_ambulances").alias(
                    "max_ambulances"
                ),
            )
            .collect()[0]
        )

        log(
            "Dispatch observations per incident: "
            f"min={dispatch_cardinality_stats['min_rows']}, "
            f"max={dispatch_cardinality_stats['max_rows']}, "
            f"avg={dispatch_cardinality_stats['avg_rows']}"
        )

        log(
            "Distinct ambulances per incident: "
            f"min={dispatch_cardinality_stats['min_ambulances']}, "
            f"max={dispatch_cardinality_stats['max_ambulances']}"
        )

        # ====================================================
        # 3. Emergency -> Dispatch ID coverage
        # ====================================================

        log("")
        log("=" * 70)
        log("3. EMERGENCY -> DISPATCH INCIDENT COVERAGE")
        log("=" * 70)

        emergency_ids = (
            emergency
            .select("incident_id")
            .distinct()
        )

        dispatch_ids = (
            dispatch
            .select("incident_id")
            .distinct()
        )

        unmatched_emergency = (
            emergency_ids
            .join(
                dispatch_ids,
                on="incident_id",
                how="left_anti"
            )
            .count()
        )

        unmatched_dispatch = (
            dispatch_ids
            .join(
                emergency_ids,
                on="incident_id",
                how="left_anti"
            )
            .count()
        )

        log(
            f"Emergency incidents without dispatch: "
            f"{unmatched_emergency}"
        )

        log(
            f"Dispatch incidents without emergency: "
            f"{unmatched_dispatch}"
        )

        # ====================================================
        # 4. Direct incident join expansion assessment
        # ====================================================

        log("")
        log("=" * 70)
        log("4. DIRECT INCIDENT JOIN EXPANSION")
        log("=" * 70)

        direct_join = (
            emergency
            .select(
                "event_id",
                "incident_id",
                col("event_timestamp")
                .alias("emergency_timestamp")
            )
            .join(
                dispatch.select(
                    "event_id",
                    "incident_id",
                    "ambulance_id",
                    col("event_timestamp")
                    .alias("dispatch_timestamp")
                ),
                on="incident_id",
                how="inner"
            )
        )

        direct_join_count = direct_join.count()

        emergency_count = emergency.count()

        expansion_factor = (
            direct_join_count / emergency_count
            if emergency_count > 0
            else 0
        )

        log(
            f"Emergency rows: {emergency_count}"
        )

        log(
            f"Direct incident join rows: "
            f"{direct_join_count}"
        )

        log(
            f"Direct join expansion factor: "
            f"{expansion_factor:.2f}x"
        )

        # ====================================================
        # 5. Emergency -> Dispatch timestamp differences
        # ====================================================

        log("")
        log("=" * 70)
        log("5. EMERGENCY -> DISPATCH TEMPORAL ASSESSMENT")
        log("=" * 70)

        # For assessment only:
        # create candidate pairs within the same incident.
        #
        # We deliberately do NOT select a final match here.

        emergency_dispatch_candidates = (
            emergency
            .select(
                col("incident_id"),
                col("event_timestamp")
                .alias("emergency_timestamp"),
            )
            .join(
                dispatch.select(
                    col("incident_id"),
                    col("event_timestamp")
                    .alias("dispatch_timestamp"),
                    col("ambulance_id"),
                ),
                on="incident_id",
                how="inner"
            )
            .withColumn(
                "time_difference_seconds",
                abs(
                    unix_timestamp(
                        col("dispatch_timestamp")
                    )
                    - unix_timestamp(
                        col("emergency_timestamp")
                    )
                )
            )
        )

        candidate_count = (
            emergency_dispatch_candidates.count()
        )

        log(
            f"Emergency-dispatch candidate pairs: "
            f"{candidate_count}"
        )

        temporal_stats = (
            emergency_dispatch_candidates
            .agg(
                min("time_difference_seconds").alias(
                    "min_seconds"
                ),
                max("time_difference_seconds").alias(
                    "max_seconds"
                ),
                avg("time_difference_seconds").alias(
                    "avg_seconds"
                ),
            )
            .collect()[0]
        )

        log(
            "Candidate time difference seconds: "
            f"min={temporal_stats['min_seconds']}, "
            f"max={temporal_stats['max_seconds']}, "
            f"avg={temporal_stats['avg_seconds']}"
        )

        # ====================================================
        # 6. Closest dispatch candidate per emergency
        # ====================================================

        log("")
        log("=" * 70)
        log("6. CLOSEST DISPATCH CANDIDATE ANALYSIS")
        log("=" * 70)

        emergency_dispatch_window = Window.partitionBy(
            "incident_id",
            "emergency_timestamp"
        ).orderBy(
            col("time_difference_seconds").asc()
        )

        closest_dispatch = (
            emergency_dispatch_candidates
            .withColumn(
                "candidate_rank",
                row_number().over(
                    emergency_dispatch_window
                )
            )
            .filter(
                col("candidate_rank") == 1
            )
        )

        closest_count = closest_dispatch.count()

        log(
            f"Emergency observations assessed: "
            f"{closest_count}"
        )

        closest_dispatch.select(
            "incident_id",
            "emergency_timestamp",
            "dispatch_timestamp",
            "ambulance_id",
            "time_difference_seconds",
        ).orderBy(
            "incident_id",
            "emergency_timestamp"
        ).show(
            100,
            truncate=False
        )

        closest_stats = (
            closest_dispatch
            .agg(
                min("time_difference_seconds").alias(
                    "min_seconds"
                ),
                max("time_difference_seconds").alias(
                    "max_seconds"
                ),
                avg("time_difference_seconds").alias(
                    "avg_seconds"
                ),
            )
            .collect()[0]
        )

        log(
            "Closest dispatch time difference seconds: "
            f"min={closest_stats['min_seconds']}, "
            f"max={closest_stats['max_seconds']}, "
            f"avg={closest_stats['avg_seconds']}"
        )

        # ====================================================
        # 7. Ambulance assignment consistency
        # ====================================================

        log("")
        log("=" * 70)
        log("7. AMBULANCE ASSIGNMENT CONSISTENCY")
        log("=" * 70)

        ambulance_consistency = (
            dispatch
            .groupBy("incident_id")
            .agg(
                countDistinct("ambulance_id")
                .alias("distinct_ambulances")
            )
            .orderBy("incident_id")
        )

        ambulance_consistency.show(
            50,
            truncate=False
        )

        inconsistent_incidents = (
            ambulance_consistency
            .filter(
                col("distinct_ambulances") != 1
            )
            .count()
        )

        log(
            f"Incidents with != 1 distinct ambulance: "
            f"{inconsistent_incidents}"
        )

        # ====================================================
        # 8. Telemetry coverage for dispatched ambulances
        # ====================================================

        log("")
        log("=" * 70)
        log("8. TELEMETRY COVERAGE FOR DISPATCHED AMBULANCES")
        log("=" * 70)

        dispatched_ambulances = (
            dispatch
            .select("ambulance_id")
            .distinct()
        )

        telemetry_coverage = (
            dispatched_ambulances
            .join(
                telemetry.select(
                    "ambulance_id"
                ).distinct(),
                on="ambulance_id",
                how="left"
            )
        )

        unmatched_telemetry_ambulances = (
            telemetry_coverage
            .filter(
                col("ambulance_id").isNull()
            )
            .count()
        )

        # Use explicit anti-join for actual unmatched count.
        unmatched_dispatched_ambulances = (
            dispatched_ambulances
            .join(
                telemetry.select(
                    "ambulance_id"
                ).distinct(),
                on="ambulance_id",
                how="left_anti"
            )
            .count()
        )

        log(
            f"Distinct dispatched ambulances: "
            f"{dispatched_ambulances.count()}"
        )

        log(
            f"Dispatched ambulances without telemetry: "
            f"{unmatched_dispatched_ambulances}"
        )

        # ====================================================
        # 9. Telemetry temporal proximity assessment
        # ====================================================

        log("")
        log("=" * 70)
        log("9. DISPATCH -> TELEMETRY TEMPORAL PROXIMITY")
        log("=" * 70)

        dispatch_telemetry_candidates = (
            dispatch
            .select(
                col("incident_id"),
                col("ambulance_id"),
                col("event_timestamp")
                .alias("dispatch_timestamp"),
            )
            .join(
                telemetry.select(
                    col("ambulance_id"),
                    col("event_timestamp")
                    .alias("telemetry_timestamp"),
                ),
                on="ambulance_id",
                how="inner"
            )
            .withColumn(
                "time_difference_seconds",
                abs(
                    unix_timestamp(
                        col("telemetry_timestamp")
                    )
                    - unix_timestamp(
                        col("dispatch_timestamp")
                    )
                )
            )
        )

        telemetry_candidate_count = (
            dispatch_telemetry_candidates.count()
        )

        log(
            f"Dispatch-telemetry candidate pairs: "
            f"{telemetry_candidate_count}"
        )

        telemetry_window = Window.partitionBy(
            "incident_id",
            "ambulance_id",
            "dispatch_timestamp"
        ).orderBy(
            col("time_difference_seconds").asc()
        )

        closest_telemetry = (
            dispatch_telemetry_candidates
            .withColumn(
                "candidate_rank",
                row_number().over(
                    telemetry_window
                )
            )
            .filter(
                col("candidate_rank") == 1
            )
        )

        closest_telemetry_stats = (
            closest_telemetry
            .agg(
                min("time_difference_seconds").alias(
                    "min_seconds"
                ),
                max("time_difference_seconds").alias(
                    "max_seconds"
                ),
                avg("time_difference_seconds").alias(
                    "avg_seconds"
                ),
            )
            .collect()[0]
        )

        log(
            "Closest dispatch-telemetry time difference seconds: "
            f"min={closest_telemetry_stats['min_seconds']}, "
            f"max={closest_telemetry_stats['max_seconds']}, "
            f"avg={closest_telemetry_stats['avg_seconds']}"
        )

        closest_telemetry.select(
            "incident_id",
            "ambulance_id",
            "dispatch_timestamp",
            "telemetry_timestamp",
            "time_difference_seconds",
        ).orderBy(
            "incident_id",
            "dispatch_timestamp"
        ).show(
            100,
            truncate=False
        )

        # ====================================================
        # 10. Final assessment summary
        # ====================================================

        log("")
        log("=" * 70)
        log("P7.6 CORRELATION ASSESSMENT SUMMARY")
        log("=" * 70)

        log(
            f"Emergency rows: {emergency_count}"
        )

        log(
            f"Dispatch rows: {dispatch.count()}"
        )

        log(
            f"Telemetry rows: {telemetry.count()}"
        )

        log(
            f"Direct emergency-dispatch join rows: "
            f"{direct_join_count}"
        )

        log(
            f"Direct join expansion factor: "
            f"{expansion_factor:.2f}x"
        )

        log(
            f"Unmatched emergency incidents: "
            f"{unmatched_emergency}"
        )

        log(
            f"Unmatched dispatch incidents: "
            f"{unmatched_dispatch}"
        )

        log(
            f"Incidents with != 1 ambulance: "
            f"{inconsistent_incidents}"
        )

        log(
            f"Dispatched ambulances without telemetry: "
            f"{unmatched_dispatched_ambulances}"
        )

        log(
            "No correlation output has been written to HDFS."
        )

        log(
            "P7.6 assessment completed. "
            "No final correlation rule has been selected."
        )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()