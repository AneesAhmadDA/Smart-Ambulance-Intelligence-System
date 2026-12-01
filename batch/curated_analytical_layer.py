from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    current_timestamp,
    row_number,
    sum as spark_sum,
    when,
)
from pyspark.sql.window import Window


# ============================================================
# P7.8 — CURATED ANALYTICAL LAYER
# Real-Time Emergency Response & Ambulance Intelligence Platform
#
# Source:
#   Phase 6 HDFS / Parquet historical data
#
# Output:
#   /data/curated/
#
# Curated datasets:
#   1. emergency_analytics
#   2. ambulance_analytics
#   3. hospital_analytics
#   4. zone_analytics
#   5. kpi_summary
#
# IMPORTANT:
#   Phase 6 source datasets are READ ONLY.
#   No Kafka access.
#   No streaming.
#   No Phase 6 source overwrite.
# ============================================================


# ============================================================
# SPARK CONFIGURATION
# ============================================================

SPARK_APP_NAME = "AmbulancePlatform-P7.8-CuratedLayer"

HDFS_BASE = "hdfs://namenode:8020"


# ============================================================
# PHASE 6 SOURCE PATHS — READ ONLY
# ============================================================

TELEMETRY_PATH = (
    f"{HDFS_BASE}/data/ambulance_telemetry"
)

EMERGENCY_PATH = (
    f"{HDFS_BASE}/data/emergency_events"
)

DISPATCH_PATH = (
    f"{HDFS_BASE}/data/dispatch_events"
)

HOSPITAL_PATH = (
    f"{HDFS_BASE}/data/hospital_capacity"
)


# ============================================================
# PHASE 7 CURATED OUTPUT PATHS
# ============================================================

CURATED_BASE = (
    f"{HDFS_BASE}/data/curated"
)

EMERGENCY_ANALYTICS_PATH = (
    f"{CURATED_BASE}/emergency_analytics"
)

AMBULANCE_ANALYTICS_PATH = (
    f"{CURATED_BASE}/ambulance_analytics"
)

HOSPITAL_ANALYTICS_PATH = (
    f"{CURATED_BASE}/hospital_analytics"
)

ZONE_ANALYTICS_PATH = (
    f"{CURATED_BASE}/zone_analytics"
)

KPI_SUMMARY_PATH = (
    f"{CURATED_BASE}/kpi_summary"
)


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[4]")
        .config(
            "spark.hadoop.fs.defaultFS",
            HDFS_BASE,
        )
        .config(
            "spark.sql.shuffle.partitions",
            "4",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ============================================================
# LOAD SOURCE DATA
# ============================================================

def load_sources(spark):

    print()
    print("=" * 70)
    print("[P7.8] Loading Phase 6 historical sources.")
    print("=" * 70)

    telemetry = spark.read.parquet(
        TELEMETRY_PATH
    )

    emergency = spark.read.parquet(
        EMERGENCY_PATH
    )

    dispatch = spark.read.parquet(
        DISPATCH_PATH
    )

    hospital = spark.read.parquet(
        HOSPITAL_PATH
    )

    telemetry_count = telemetry.count()
    emergency_count = emergency.count()
    dispatch_count = dispatch.count()
    hospital_count = hospital.count()

    print(
        f"[P7.8] Telemetry source rows: "
        f"{telemetry_count}"
    )

    print(
        f"[P7.8] Emergency source rows: "
        f"{emergency_count}"
    )

    print(
        f"[P7.8] Dispatch source rows: "
        f"{dispatch_count}"
    )

    print(
        f"[P7.8] Hospital source rows: "
        f"{hospital_count}"
    )

    if telemetry_count == 0:
        raise RuntimeError(
            "[P7.8] FAIL | Telemetry source is empty."
        )

    if emergency_count == 0:
        raise RuntimeError(
            "[P7.8] FAIL | Emergency source is empty."
        )

    if dispatch_count == 0:
        raise RuntimeError(
            "[P7.8] FAIL | Dispatch source is empty."
        )

    if hospital_count == 0:
        raise RuntimeError(
            "[P7.8] FAIL | Hospital source is empty."
        )

    return (
        telemetry,
        emergency,
        dispatch,
        hospital,
    )


# ============================================================
# LATEST TELEMETRY
#
# Grain:
#   One latest observation per ambulance.
#
# Deterministic ordering:
#   event_timestamp DESC
#   event_id DESC
# ============================================================

def build_latest_telemetry(telemetry):

    window = (
        Window
        .partitionBy("ambulance_id")
        .orderBy(
            col("event_timestamp").desc(),
            col("event_id").desc(),
        )
    )

    latest = (
        telemetry
        .withColumn(
            "row_num",
            row_number().over(window),
        )
        .filter(
            col("row_num") == 1
        )
        .drop("row_num")
        .select(
            "ambulance_id",
            "event_timestamp",
            "event_date",
            "latitude",
            "longitude",
            "speed_kmh",
            "heading",
            "fuel_level_pct",
            "engine_temperature_c",
            "battery_voltage",
            "status",
        )
    )

    return latest


# ============================================================
# LATEST EMERGENCY
#
# Grain:
#   One latest observation per logical incident.
# ============================================================

def build_latest_emergency(emergency):

    window = (
        Window
        .partitionBy("incident_id")
        .orderBy(
            col("event_timestamp").desc(),
            col("event_id").desc(),
        )
    )

    latest = (
        emergency
        .withColumn(
            "row_num",
            row_number().over(window),
        )
        .filter(
            col("row_num") == 1
        )
        .drop("row_num")
        .select(
            "incident_id",
            "event_id",
            "event_timestamp",
            "event_date",
            "incident_type",
            "severity",
            "latitude",
            "longitude",
            "zone_id",
            "status",
        )
    )

    return latest


# ============================================================
# LATEST HOSPITAL
#
# Grain:
#   One latest observation per hospital.
# ============================================================

def build_latest_hospital(hospital):

    window = (
        Window
        .partitionBy("hospital_id")
        .orderBy(
            col("event_timestamp").desc(),
            col("event_id").desc(),
        )
    )

    latest = (
        hospital
        .withColumn(
            "row_num",
            row_number().over(window),
        )
        .filter(
            col("row_num") == 1
        )
        .drop("row_num")
        .withColumn(
            "emergency_beds_occupied",
            (
                col("emergency_beds_total")
                - col("emergency_beds_available")
            ),
        )
        .withColumn(
            "icu_beds_occupied",
            (
                col("icu_beds_total")
                - col("icu_beds_available")
            ),
        )
        .withColumn(
            "emergency_load_pct",
            when(
                col("emergency_beds_total") > 0,
                (
                    col("emergency_beds_total")
                    - col("emergency_beds_available")
                )
                / col("emergency_beds_total")
                * 100.0,
            ).otherwise(0.0),
        )
        .withColumn(
            "icu_load_pct",
            when(
                col("icu_beds_total") > 0,
                (
                    col("icu_beds_total")
                    - col("icu_beds_available")
                )
                / col("icu_beds_total")
                * 100.0,
            ).otherwise(0.0),
        )
        .select(
            "hospital_id",
            "event_timestamp",
            "event_date",
            "status",
            "emergency_beds_total",
            "emergency_beds_available",
            "emergency_beds_occupied",
            "emergency_load_pct",
            "icu_beds_total",
            "icu_beds_available",
            "icu_beds_occupied",
            "icu_load_pct",
        )
    )

    return latest


# ============================================================
# EMERGENCY ANALYTICS
#
# P7.6 VALIDATED CORRELATION RULE:
#
# Emergency
#     |
#     | incident_id + exact event_timestamp
#     v
# Dispatch
#     |
#     | ambulance_id + exact event_timestamp
#     v
# Telemetry
#
# IMPORTANT:
#   Never use incident_id alone.
#   P7.6 proved that incident_id-only joining creates
#   an 8x expansion risk.
# ============================================================

def build_emergency_analytics(
    emergency,
    dispatch,
    telemetry,
):
    # --------------------------------------------------------
    # 1. Select and deduplicate emergency observations
    # --------------------------------------------------------
    emergency_selected = (
        emergency
        .select(
            "incident_id",
            "event_id",
            "event_timestamp",
            "incident_type",
            "severity",
            "latitude",
            "longitude",
            "zone_id",
            "status",
        )
        .dropDuplicates([
            "incident_id",
            "event_id",
            "event_timestamp",
            "incident_type",
            "severity",
            "latitude",
            "longitude",
            "zone_id",
            "status",
        ])
        .alias("e")
    )

    # --------------------------------------------------------
    # 2. Select and deduplicate dispatch observations
    # --------------------------------------------------------
    dispatch_selected = (
        dispatch
        .select(
            "incident_id",
            "ambulance_id",
            "event_timestamp",
            "event_type",
            "priority",
            "dispatch_center_id",
        )
        .dropDuplicates([
            "incident_id",
            "ambulance_id",
            "event_timestamp",
            "event_type",
            "priority",
            "dispatch_center_id",
        ])
        .alias("d")
    )

    # --------------------------------------------------------
    # 3. Select telemetry and enforce unique join keys
    # --------------------------------------------------------
    telemetry_selected = (
        telemetry
        .select(
            "ambulance_id",
            "event_timestamp",
            "speed_kmh",
            "fuel_level_pct",
            "engine_temperature_c",
            "battery_voltage",
            "status",
            "latitude",
            "longitude",
        )
        .dropDuplicates([
            "ambulance_id",
            "event_timestamp",
        ])
        .alias("t")
    )

    # --------------------------------------------------------
    # 4. Emergency -> Dispatch
    #
    # Keep INNER JOIN: emergency observations must match
    # dispatch observations using incident_id and timestamp.
    # --------------------------------------------------------
    emergency_dispatch = (
        emergency_selected
        .join(
            dispatch_selected,
            (
                (
                    col("e.incident_id")
                    == col("d.incident_id")
                )
                &
                (
                    col("e.event_timestamp")
                    == col("d.event_timestamp")
                )
            ),
            "inner",
        )
    )

    # --------------------------------------------------------
    # 5. Validate emergency-to-dispatch matching
    # --------------------------------------------------------
    print("[P7.8 DEBUG] Unmatched emergency observations:")

    (
        emergency_selected
        .join(
            dispatch_selected,
            (
                (
                    col("e.incident_id")
                    == col("d.incident_id")
                )
                &
                (
                    col("e.event_timestamp")
                    == col("d.event_timestamp")
                )
            ),
            "left_anti",
        )
        .select(
            col("e.incident_id").alias("incident_id"),
            col("e.event_id").alias("event_id"),
            col("e.event_timestamp").alias("event_timestamp"),
        )
        .orderBy("event_timestamp")
        .show(50, truncate=False)
    )

    unmatched_emergency_count = (
        emergency_selected
        .join(
            dispatch_selected,
            (
                (
                    col("e.incident_id")
                    == col("d.incident_id")
                )
                &
                (
                    col("e.event_timestamp")
                    == col("d.event_timestamp")
                )
            ),
            "left_anti",
        )
        .count()
    )

    print(
        "[P7.8 DEBUG] Unmatched emergency count:",
        unmatched_emergency_count,
    )

    print(
        "[P7.8 DEBUG] Emergency source rows:",
        emergency.count(),
    )

    print(
        "[P7.8 DEBUG] Emergency + Dispatch rows:",
        emergency_dispatch.count(),
    )

    # --------------------------------------------------------
    # 6. Check emergency/dispatch correlation uniqueness
    # --------------------------------------------------------
    print(
        "[P7.8 DEBUG] Duplicate Emergency + Dispatch correlations:"
    )

    (
        emergency_dispatch
        .groupBy(
            col("e.incident_id"),
            col("e.event_timestamp"),
        )
        .count()
        .filter(col("count") > 1)
        .show(20, truncate=False)
    )

    # --------------------------------------------------------
    # 7. Emergency + Dispatch -> Telemetry
    #
    # IMPORTANT FIX:
    # Use LEFT JOIN instead of INNER JOIN.
    #
    # An emergency/dispatch observation must remain in the
    # analytical dataset even when telemetry has no record
    # at the exact ambulance_id + event_timestamp.
    #
    # Missing telemetry measurements remain NULL.
    # --------------------------------------------------------
    correlated = (
        emergency_dispatch
        .join(
            telemetry_selected,
            (
                (
                    col("d.ambulance_id")
                    == col("t.ambulance_id")
                )
                &
                (
                    col("d.event_timestamp")
                    == col("t.event_timestamp")
                )
            ),
            "left",
        )
        .select(
            col("e.incident_id").alias(
                "incident_id"
            ),

            col("e.event_id").alias(
                "emergency_event_id"
            ),

            col("e.event_timestamp").alias(
                "event_timestamp"
            ),

            col("e.incident_type").alias(
                "incident_type"
            ),

            col("e.severity").alias(
                "severity"
            ),

            col("e.latitude").alias(
                "incident_latitude"
            ),

            col("e.longitude").alias(
                "incident_longitude"
            ),

            col("e.zone_id").alias(
                "zone_id"
            ),

            col("e.status").alias(
                "emergency_status"
            ),

            col("d.ambulance_id").alias(
                "ambulance_id"
            ),

            col("d.event_type").alias(
                "dispatch_event_type"
            ),

            col("d.priority").alias(
                "priority"
            ),

            col("d.dispatch_center_id").alias(
                "dispatch_center_id"
            ),

            col("t.speed_kmh").alias(
                "ambulance_speed_kmh"
            ),

            col("t.fuel_level_pct").alias(
                "fuel_level_pct"
            ),

            col("t.engine_temperature_c").alias(
                "engine_temperature_c"
            ),

            col("t.battery_voltage").alias(
                "battery_voltage"
            ),

            col("t.status").alias(
                "ambulance_status"
            ),

            col("t.latitude").alias(
                "ambulance_latitude"
            ),

            col("t.longitude").alias(
                "ambulance_longitude"
            ),
        )
    )

    # --------------------------------------------------------
    # 8. Validate final emergency correlation uniqueness
    # --------------------------------------------------------
    print(
        "[P7.8 DEBUG] Duplicate final emergency correlations:"
    )

    (
        correlated
        .groupBy(
            "incident_id",
            "event_timestamp",
        )
        .count()
        .filter(col("count") > 1)
        .show(50, truncate=False)
    )

    final_duplicate_count = (
        correlated
        .groupBy(
            "incident_id",
            "event_timestamp",
        )
        .count()
        .filter(col("count") > 1)
        .count()
    )

    print(
        "[P7.8 DEBUG] Final duplicate correlation count:",
        final_duplicate_count,
    )

    print(
        "[P7.8 DEBUG] Final emergency analytics rows:",
        correlated.count(),
    )

    return correlated
# ============================================================
# AMBULANCE ANALYTICS
#
# Grain:
#   One latest observation per observed ambulance.
# ============================================================

def build_ambulance_analytics(
    latest_telemetry
):

    return (
        latest_telemetry
        .withColumn(
            "operational_state",
            when(
                col("status") == "AVAILABLE",
                "AVAILABLE",
            )
            .when(
                col("status") == "OUT_OF_SERVICE",
                "OUT_OF_SERVICE",
            )
            .otherwise(
                "ON_MISSION"
            ),
        )
        .select(
            "ambulance_id",
            "event_timestamp",
            "event_date",
            "latitude",
            "longitude",
            "speed_kmh",
            "heading",
            "fuel_level_pct",
            "engine_temperature_c",
            "battery_voltage",
            "status",
            "operational_state",
        )
    )


# ============================================================
# HOSPITAL ANALYTICS
#
# Grain:
#   One latest observation per observed hospital.
# ============================================================

def build_hospital_analytics(
    latest_hospital
):

    return (
        latest_hospital
        .select(
            "hospital_id",
            "event_timestamp",
            "event_date",
            "status",
            "emergency_beds_total",
            "emergency_beds_available",
            "emergency_beds_occupied",
            "emergency_load_pct",
            "icu_beds_total",
            "icu_beds_available",
            "icu_beds_occupied",
            "icu_load_pct",
        )
        .withColumn(
            "is_high_load",
            when(
                col("status").isin(
                    "HIGH_LOAD",
                    "CRITICAL",
                ),
                1,
            ).otherwise(0),
        )
    )


# ============================================================
# ZONE ANALYTICS
#
# IMPORTANT:
#   This represents OBSERVED historical zones.
#
#   The simulator has 6 configured zones, but the current
#   historical dataset contains only 4 observed zones:
#
#       ZONE-01
#       ZONE-03
#       ZONE-04
#       ZONE-06
#
#   Therefore we do NOT manufacture rows for zones that
#   have no historical observations.
# ============================================================

def build_zone_analytics(emergency):

    severity_rank_expression = (
        when(
            col("severity") == "LOW",
            1.0,
        )
        .when(
            col("severity") == "MEDIUM",
            2.0,
        )
        .when(
            col("severity") == "HIGH",
            3.0,
        )
        .when(
            col("severity") == "CRITICAL",
            4.0,
        )
    )

    return (
        emergency
        .groupBy("zone_id")
        .agg(
            countDistinct(
                "incident_id"
            ).alias(
                "unique_incidents"
            ),

            count("*").alias(
                "emergency_observations"
            ),

            avg(
                severity_rank_expression
            ).alias(
                "average_severity_rank"
            ),

            spark_sum(
                when(
                    col("severity") == "LOW",
                    1,
                ).otherwise(0)
            ).alias(
                "low_severity_observations"
            ),

            spark_sum(
                when(
                    col("severity") == "MEDIUM",
                    1,
                ).otherwise(0)
            ).alias(
                "medium_severity_observations"
            ),

            spark_sum(
                when(
                    col("severity") == "HIGH",
                    1,
                ).otherwise(0)
            ).alias(
                "high_severity_observations"
            ),

            spark_sum(
                when(
                    col("severity") == "CRITICAL",
                    1,
                ).otherwise(0)
            ).alias(
                "critical_severity_observations"
            ),
        )
        .orderBy("zone_id")
    )


# ============================================================
# KPI SUMMARY
#
# Supported by current P7 data:
#
#   Active Emergencies
#   Available Ambulances
#   Ambulances On Mission
#   Out-of-Service Ambulances
#   Hospitals Under High Load
#   Average Hospital Emergency Load
#   Average ICU Load
#
# Unsupported KPIs from P7.7 are intentionally NOT fabricated.
# ============================================================

def build_kpi_summary(
    latest_telemetry,
    latest_emergency,
    latest_hospital,
):

    spark = latest_telemetry.sparkSession

    # --------------------------------------------------------
    # Fleet
    # --------------------------------------------------------

    total_ambulances = (
        latest_telemetry
        .select("ambulance_id")
        .distinct()
        .count()
    )

    available_ambulances = (
        latest_telemetry
        .filter(
            col("status") == "AVAILABLE"
        )
        .select("ambulance_id")
        .distinct()
        .count()
    )

    mission_ambulances = (
        latest_telemetry
        .filter(
            col("status").isin(
                "DISPATCHED",
                "EN_ROUTE_TO_SCENE",
                "ARRIVED_AT_SCENE",
                "PATIENT_ONBOARD",
                "EN_ROUTE_TO_HOSPITAL",
                "AT_HOSPITAL",
                "RETURNING",
            )
        )
        .select("ambulance_id")
        .distinct()
        .count()
    )

    out_of_service = (
        latest_telemetry
        .filter(
            col("status") == "OUT_OF_SERVICE"
        )
        .select("ambulance_id")
        .distinct()
        .count()
    )

    # --------------------------------------------------------
    # Active emergencies
    # --------------------------------------------------------

    active_emergencies = (
        latest_emergency
        .filter(
            col("status") != "CLOSED"
        )
        .select("incident_id")
        .distinct()
        .count()
    )

    # --------------------------------------------------------
    # Hospital KPIs
    # --------------------------------------------------------

    hospitals_under_high_load = (
        latest_hospital
        .filter(
            col("status").isin(
                "HIGH_LOAD",
                "CRITICAL",
            )
        )
        .select("hospital_id")
        .distinct()
        .count()
    )

    hospital_metrics = (
        latest_hospital
        .agg(
            avg(
                "emergency_load_pct"
            ).alias(
                "average_emergency_load"
            ),

            avg(
                "icu_load_pct"
            ).alias(
                "average_icu_load"
            ),
        )
        .collect()[0]
    )

    average_emergency_load = (
        hospital_metrics[
            "average_emergency_load"
        ]
    )

    average_icu_load = (
        hospital_metrics[
            "average_icu_load"
        ]
    )

    if average_emergency_load is None:
        average_emergency_load = 0.0

    if average_icu_load is None:
        average_icu_load = 0.0

    # --------------------------------------------------------
    # Create one batch-level KPI row
    # --------------------------------------------------------

    return (
        spark
        .createDataFrame(
            [
                (
                    total_ambulances,
                    active_emergencies,
                    available_ambulances,
                    mission_ambulances,
                    out_of_service,
                    hospitals_under_high_load,
                    float(
                        average_emergency_load
                    ),
                    float(
                        average_icu_load
                    ),
                )
            ],
            [
                "total_ambulances",
                "active_emergencies",
                "available_ambulances",
                "ambulances_on_mission",
                "out_of_service_ambulances",
                "hospitals_under_high_load",
                "average_hospital_emergency_load_pct",
                "average_icu_load_pct",
            ],
        )
        .withColumn(
            "batch_generated_timestamp",
            current_timestamp(),
        )
    )


# ============================================================
# VALIDATION
# ============================================================

def validate_curated_datasets(
    emergency_source,
    telemetry_source,
    hospital_source,
    emergency_analytics,
    ambulance_analytics,
    hospital_analytics,
    zone_analytics,
    kpi_summary,
):

    print()
    print("=" * 70)
    print("[P7.8] CURATED DATASET VALIDATION")
    print("=" * 70)

    # --------------------------------------------------------
    # Derive expectations from actual source data.
    #
    # IMPORTANT:
    #   These are NOT hard-coded.
    # --------------------------------------------------------

    expected_emergency_rows = ((
    emergency_source
    .select(
        "incident_id",
        "event_id",
        "event_timestamp",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
    )
    .dropDuplicates([
        "incident_id",
        "event_id",
        "event_timestamp",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
    ])
    .count()
    )
    )

    expected_ambulance_count = (
        telemetry_source
        .select("ambulance_id")
        .distinct()
        .count()
    )

    expected_hospital_count = (
        hospital_source
        .select("hospital_id")
        .distinct()
        .count()
    )

    expected_zone_count = (
        emergency_source
        .select("zone_id")
        .where(
            col("zone_id").isNotNull()
        )
        .distinct()
        .count()
    )

    # --------------------------------------------------------
    # Actual curated counts
    # --------------------------------------------------------

    emergency_count = (
        emergency_analytics.count()
    )

    ambulance_count = (
        ambulance_analytics.count()
    )

    hospital_count = (
        hospital_analytics.count()
    )

    zone_count = (
        zone_analytics.count()
    )

    kpi_count = (
        kpi_summary.count()
    )

    print(
        f"[P7.8] Emergency analytics rows: "
        f"{emergency_count}"
    )

    print(
        f"[P7.8] Ambulance analytics rows: "
        f"{ambulance_count}"
    )

    print(
        f"[P7.8] Hospital analytics rows: "
        f"{hospital_count}"
    )

    print(
        f"[P7.8] Zone analytics rows: "
        f"{zone_count}"
    )

    print(
        f"[P7.8] KPI summary rows: "
        f"{kpi_count}"
    )

    print()
    print(
        "[P7.8] Expected values derived from "
        "actual Phase 7 source data:"
    )

    print(
        f"[P7.8] Normalized emergency observations: "
        f"{expected_emergency_rows}"
    )
    print(f"[P7.8] Raw emergency source rows: {emergency_source.count()}")
    print(
        f"[P7.8] Expected ambulances: "
        f"{expected_ambulance_count}"
    )

    print(
        f"[P7.8] Expected hospitals: "
        f"{expected_hospital_count}"
    )

    print(
        f"[P7.8] Expected observed zones: "
        f"{expected_zone_count}"
    )

    # --------------------------------------------------------
    # Row-count validations
    # --------------------------------------------------------

    if emergency_count != expected_emergency_rows:

        raise RuntimeError(
            "[P7.8] FAIL | Emergency analytics row "
            "count does not match emergency source "
            "observation count."
        )

    if ambulance_count != expected_ambulance_count:

        raise RuntimeError(
            "[P7.8] FAIL | Ambulance analytics should "
            "contain one latest observation per observed "
            "ambulance."
        )

    if hospital_count != expected_hospital_count:

        raise RuntimeError(
            "[P7.8] FAIL | Hospital analytics should "
            "contain one latest observation per observed "
            "hospital."
        )

    if zone_count != expected_zone_count:

        raise RuntimeError(
            "[P7.8] FAIL | Zone analytics should contain "
            "one row per observed historical zone."
        )

    if kpi_count != 1:

        raise RuntimeError(
            "[P7.8] FAIL | KPI summary should contain "
            "exactly one batch-level row."
        )

    # --------------------------------------------------------
    # Entity uniqueness
    # --------------------------------------------------------

    duplicate_ambulance_entities = (
        ambulance_analytics
        .groupBy("ambulance_id")
        .count()
        .filter(
            col("count") != 1
        )
        .count()
    )

    if duplicate_ambulance_entities != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Ambulance analytics contains "
            "duplicate ambulance entities."
        )

    duplicate_hospital_entities = (
        hospital_analytics
        .groupBy("hospital_id")
        .count()
        .filter(
            col("count") != 1
        )
        .count()
    )

    if duplicate_hospital_entities != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Hospital analytics contains "
            "duplicate hospital entities."
        )

    duplicate_zone_entities = (
        zone_analytics
        .groupBy("zone_id")
        .count()
        .filter(
            col("count") != 1
        )
        .count()
    )

    if duplicate_zone_entities != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Zone analytics contains "
            "duplicate zone entities."
        )

    # --------------------------------------------------------
    # Emergency correlation uniqueness
    #
    # P7.6 grain:
    #   incident_id + event_timestamp
    # --------------------------------------------------------

    duplicate_correlations = (
        emergency_analytics
        .groupBy(
            "incident_id",
            "event_timestamp",
        )
        .count()
        .filter(
            col("count") > 1
        )
        .count()
    )

    if duplicate_correlations != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Emergency analytics contains "
            "duplicate incident/timestamp correlations."
        )

    # --------------------------------------------------------
    # Null checks on key fields
    # --------------------------------------------------------

    emergency_nulls = (
        emergency_analytics
        .filter(
            col("incident_id").isNull()
            | col("event_timestamp").isNull()
            | col("ambulance_id").isNull()
            | col("zone_id").isNull()
        )
        .count()
    )

    if emergency_nulls != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Emergency analytics contains "
            "null key fields."
        )

    ambulance_nulls = (
        ambulance_analytics
        .filter(
            col("ambulance_id").isNull()
            | col("event_timestamp").isNull()
            | col("status").isNull()
        )
        .count()
    )

    if ambulance_nulls != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Ambulance analytics contains "
            "null key fields."
        )

    hospital_nulls = (
        hospital_analytics
        .filter(
            col("hospital_id").isNull()
            | col("event_timestamp").isNull()
            | col("status").isNull()
        )
        .count()
    )

    if hospital_nulls != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Hospital analytics contains "
            "null key fields."
        )

    zone_nulls = (
        zone_analytics
        .filter(
            col("zone_id").isNull()
        )
        .count()
    )

    if zone_nulls != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Zone analytics contains "
            "null zone_id."
        )

    # --------------------------------------------------------
    # Hospital utilization validation
    # --------------------------------------------------------

    invalid_hospital_loads = (
        hospital_analytics
        .filter(
            (col("emergency_load_pct") < 0)
            |
            (col("emergency_load_pct") > 100)
            |
            (col("icu_load_pct") < 0)
            |
            (col("icu_load_pct") > 100)
        )
        .count()
    )

    if invalid_hospital_loads != 0:

        raise RuntimeError(
            "[P7.8] FAIL | Hospital utilization values "
            "must remain between 0 and 100 percent."
        )

    # --------------------------------------------------------
    # KPI reconciliation
    # --------------------------------------------------------

    kpi = (
        kpi_summary
        .collect()[0]
    )

    fleet_total = (
        kpi["available_ambulances"]
        + kpi["ambulances_on_mission"]
        + kpi["out_of_service_ambulances"]
    )

    if fleet_total != kpi["total_ambulances"]:

        raise RuntimeError(
            "[P7.8] FAIL | Ambulance fleet KPI states "
            "do not reconcile to total fleet."
        )

    if (
        kpi["total_ambulances"]
        != expected_ambulance_count
    ):

        raise RuntimeError(
            "[P7.8] FAIL | KPI total ambulance count "
            "does not match observed source fleet."
        )

    if not (
        0
        <= kpi[
            "average_hospital_emergency_load_pct"
        ]
        <= 100
    ):

        raise RuntimeError(
            "[P7.8] FAIL | Average emergency hospital "
            "load is outside 0-100 percent."
        )

    if not (
        0
        <= kpi[
            "average_icu_load_pct"
        ]
        <= 100
    ):

        raise RuntimeError(
            "[P7.8] FAIL | Average ICU load is outside "
            "0-100 percent."
        )

    # --------------------------------------------------------
    # PASS messages
    # --------------------------------------------------------

    print()
    print(
        "[P7.8] PASS | Curated row counts validated."
    )

    print(
        "[P7.8] PASS | Ambulance entity uniqueness "
        "validated."
    )

    print(
        "[P7.8] PASS | Hospital entity uniqueness "
        "validated."
    )

    print(
        "[P7.8] PASS | Observed zone grain validated."
    )

    print(
        "[P7.8] PASS | Emergency correlation grain "
        "validated."
    )

    print(
        "[P7.8] PASS | Required key fields contain "
        "no nulls."
    )

    print(
        "[P7.8] PASS | Hospital utilization ranges "
        "validated."
    )

    print(
        "[P7.8] PASS | KPI fleet reconciliation "
        "validated."
    )


# ============================================================
# WRITE CURATED DATASET
# ============================================================

def write_curated(
    df,
    path,
    dataset_name,
):

    row_count = df.count()

    print()
    print(
        f"[P7.8] Writing {dataset_name}."
    )

    print(
        f"[P7.8] Rows: {row_count}"
    )

    print(
        f"[P7.8] Path: {path}"
    )

    (
        df
        .write
        .mode("overwrite")
        .format("parquet")
        .save(path)
    )

    print(
        f"[P7.8] {dataset_name} written successfully."
    )


# ============================================================
# MAIN
# ============================================================

def main():

    spark = None

    try:

        spark = create_spark_session()

        print()
        print("=" * 70)
        print(
            "[P7.8] CURATED ANALYTICAL LAYER"
        )
        print("=" * 70)

        print(
            f"[P7.8] Spark version: "
            f"{spark.version}"
        )

        print(
            f"[P7.8] Curated base: "
            f"{CURATED_BASE}"
        )

        # ----------------------------------------------------
        # 1. Load source data
        # ----------------------------------------------------

        (
            telemetry,
            emergency,
            dispatch,
            hospital,
        ) = load_sources(spark)

        # ----------------------------------------------------
        # 2. Build latest entity snapshots
        # ----------------------------------------------------

        print()
        print(
            "[P7.8] Building latest entity snapshots."
        )

        latest_telemetry = (
            build_latest_telemetry(
                telemetry
            )
        )

        latest_emergency = (
            build_latest_emergency(
                emergency
            )
        )

        latest_hospital = (
            build_latest_hospital(
                hospital
            )
        )

        # Materialize because these are reused.
        latest_telemetry.cache()
        latest_emergency.cache()
        latest_hospital.cache()

        latest_telemetry_count = (
            latest_telemetry.count()
        )

        latest_emergency_count = (
            latest_emergency.count()
        )

        latest_hospital_count = (
            latest_hospital.count()
        )

        print(
            f"[P7.8] Latest ambulance entities: "
            f"{latest_telemetry_count}"
        )

        print(
            f"[P7.8] Latest incident entities: "
            f"{latest_emergency_count}"
        )

        print(
            f"[P7.8] Latest hospital entities: "
            f"{latest_hospital_count}"
        )

        # ----------------------------------------------------
        # 3. Build emergency analytics
        # ----------------------------------------------------

        print()
        print(
            "[P7.8] Building emergency analytics."
        )

        emergency_analytics = (
            build_emergency_analytics(
                emergency,
                dispatch,
                telemetry,
            )
        )

        # ----------------------------------------------------
        # 4. Build ambulance analytics
        # ----------------------------------------------------

        print(
            "[P7.8] Building ambulance analytics."
        )

        ambulance_analytics = (
            build_ambulance_analytics(
                latest_telemetry
            )
        )

        # ----------------------------------------------------
        # 5. Build hospital analytics
        # ----------------------------------------------------

        print(
            "[P7.8] Building hospital analytics."
        )

        hospital_analytics = (
            build_hospital_analytics(
                latest_hospital
            )
        )

        # ----------------------------------------------------
        # 6. Build zone analytics
        # ----------------------------------------------------

        print(
            "[P7.8] Building zone analytics."
        )

        zone_analytics = (
            build_zone_analytics(
                emergency
            )
        )

        # ----------------------------------------------------
        # 7. Build KPI summary
        # ----------------------------------------------------

        print(
            "[P7.8] Building KPI summary."
        )

        kpi_summary = (
            build_kpi_summary(
                latest_telemetry,
                latest_emergency,
                latest_hospital,
            )
        )

        # ----------------------------------------------------
        # 8. VALIDATE BEFORE WRITING
        #
        # This is intentional.
        #
        # If validation fails, no incomplete curated dataset
        # is written.
        # ----------------------------------------------------

        validate_curated_datasets(
            emergency_source=emergency,
            telemetry_source=telemetry,
            hospital_source=hospital,
            emergency_analytics=emergency_analytics,
            ambulance_analytics=ambulance_analytics,
            hospital_analytics=hospital_analytics,
            zone_analytics=zone_analytics,
            kpi_summary=kpi_summary,
        )

        # ----------------------------------------------------
        # 9. Write curated datasets
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print(
            "[P7.8] Writing curated analytical layer."
        )
        print("=" * 70)

        write_curated(
            emergency_analytics,
            EMERGENCY_ANALYTICS_PATH,
            "emergency_analytics",
        )

        write_curated(
            ambulance_analytics,
            AMBULANCE_ANALYTICS_PATH,
            "ambulance_analytics",
        )

        write_curated(
            hospital_analytics,
            HOSPITAL_ANALYTICS_PATH,
            "hospital_analytics",
        )

        write_curated(
            zone_analytics,
            ZONE_ANALYTICS_PATH,
            "zone_analytics",
        )

        write_curated(
            kpi_summary,
            KPI_SUMMARY_PATH,
            "kpi_summary",
        )

        # ----------------------------------------------------
        # 10. Final output previews
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print(
            "[P7.8] ZONE ANALYTICS"
        )
        print("=" * 70)

        zone_analytics.show(
            truncate=False
        )

        print()
        print("=" * 70)
        print(
            "[P7.8] KPI SUMMARY"
        )
        print("=" * 70)

        kpi_summary.show(
            truncate=False
        )

        # ----------------------------------------------------
        # 11. Final success
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print(
            "[P7.8] CURATED ANALYTICAL LAYER "
            "COMPLETED SUCCESSFULLY"
        )
        print("=" * 70)

        print(
            "[P7.8] Phase 6 source datasets were "
            "NOT modified."
        )

        print(
            "[P7.8] Curated datasets written under:"
        )

        print(
            f"[P7.8] {CURATED_BASE}"
        )

        print()
        print(
            "[P7.8] Dataset paths:"
        )

        print(
            f"[P7.8] {EMERGENCY_ANALYTICS_PATH}"
        )

        print(
            f"[P7.8] {AMBULANCE_ANALYTICS_PATH}"
        )

        print(
            f"[P7.8] {HOSPITAL_ANALYTICS_PATH}"
        )

        print(
            f"[P7.8] {ZONE_ANALYTICS_PATH}"
        )

        print(
            f"[P7.8] {KPI_SUMMARY_PATH}"
        )

        print("=" * 70)

    except Exception as exc:

        print()
        print("=" * 70)
        print(
            "[P7.8] CURATED ANALYTICAL LAYER FAILED"
        )
        print("=" * 70)

        print(
            f"[P7.8] Error: {exc}"
        )

        raise

    finally:

        if spark is not None:

            print()
            print(
                "[P7.8] Stopping Spark session."
            )

            spark.stop()

            print(
                "[P7.8] Spark session stopped cleanly."
            )


if __name__ == "__main__":
    main()