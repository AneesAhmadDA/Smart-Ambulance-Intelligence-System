from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    countDistinct,
    lit,
    max as spark_max,
    row_number,
    sum as spark_sum,
    when,
)
from pyspark.sql.window import Window


# ============================================================
# P7.7 — HISTORICAL KPI LAYER
# Real-Time Emergency Response & Ambulance Intelligence Platform
# ============================================================

SPARK_APP_NAME = "AmbulancePlatform-P7.7-KPILayer"

HDFS_BASE = "hdfs://namenode:8020"

TELEMETRY_PATH = f"{HDFS_BASE}/data/ambulance_telemetry"
EMERGENCY_PATH = f"{HDFS_BASE}/data/emergency_events"
DISPATCH_PATH = f"{HDFS_BASE}/data/dispatch_events"
HOSPITAL_PATH = f"{HDFS_BASE}/data/hospital_capacity"


def create_spark_session():
    return (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[4]")
        .config("spark.hadoop.fs.defaultFS", HDFS_BASE)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def load_sources(spark):
    print("[P7.7] Loading historical HDFS datasets.")

    telemetry = spark.read.parquet(TELEMETRY_PATH)
    emergency = spark.read.parquet(EMERGENCY_PATH)
    dispatch = spark.read.parquet(DISPATCH_PATH)
    hospital = spark.read.parquet(HOSPITAL_PATH)

    print(f"[P7.7] Telemetry rows: {telemetry.count()}")
    print(f"[P7.7] Emergency rows: {emergency.count()}")
    print(f"[P7.7] Dispatch rows: {dispatch.count()}")
    print(f"[P7.7] Hospital rows: {hospital.count()}")

    return telemetry, emergency, dispatch, hospital


# ============================================================
# LATEST ENTITY SNAPSHOTS
# ============================================================

def latest_telemetry(telemetry):
    """
    Latest telemetry observation per ambulance.

    This is required for current-state fleet KPIs.
    """

    window = Window.partitionBy("ambulance_id").orderBy(
        col("event_timestamp").desc()
    )

    return (
        telemetry
        .withColumn("row_num", row_number().over(window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )


def latest_emergency(emergency):
    """
    Latest historical observation per logical incident.
    """

    window = Window.partitionBy("incident_id").orderBy(
        col("event_timestamp").desc()
    )

    return (
        emergency
        .withColumn("row_num", row_number().over(window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )


def latest_hospital(hospital):
    """
    Latest historical observation per hospital.
    """

    window = Window.partitionBy("hospital_id").orderBy(
        col("event_timestamp").desc()
    )

    return (
        hospital
        .withColumn("row_num", row_number().over(window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )


# ============================================================
# KPI 1 — ACTIVE EMERGENCIES
# ============================================================

def calculate_active_emergencies(latest_emergency_df):

    active = (
        latest_emergency_df
        .filter(col("status") != "CLOSED")
        .agg(countDistinct("incident_id").alias("active_emergencies"))
        .collect()[0]["active_emergencies"]
    )

    print()
    print("[P7.7] KPI — Active Emergencies")
    print(f"[P7.7] Active emergencies: {active}")

    return active


# ============================================================
# KPI 2 — AVAILABLE AMBULANCES
# ============================================================

def calculate_available_ambulances(latest_telemetry_df):

    available = (
        latest_telemetry_df
        .filter(col("status") == "AVAILABLE")
        .agg(countDistinct("ambulance_id").alias("available_ambulances"))
        .collect()[0]["available_ambulances"]
    )

    print()
    print("[P7.7] KPI — Available Ambulances")
    print(f"[P7.7] Available ambulances: {available}")

    return available


# ============================================================
# KPI 3 — AMBULANCES ON MISSION
# ============================================================

def calculate_ambulances_on_mission(latest_telemetry_df):

    mission_statuses = [
        "DISPATCHED",
        "EN_ROUTE_TO_SCENE",
        "ARRIVED_AT_SCENE",
        "PATIENT_ONBOARD",
        "EN_ROUTE_TO_HOSPITAL",
        "AT_HOSPITAL",
        "RETURNING",
    ]

    on_mission = (
        latest_telemetry_df
        .filter(col("status").isin(mission_statuses))
        .agg(countDistinct("ambulance_id").alias("ambulances_on_mission"))
        .collect()[0]["ambulances_on_mission"]
    )

    print()
    print("[P7.7] KPI — Ambulances On Mission")
    print(f"[P7.7] Ambulances on mission: {on_mission}")

    return on_mission


# ============================================================
# KPI 4 — OUT-OF-SERVICE AMBULANCES
# ============================================================

def calculate_out_of_service(latest_telemetry_df):

    out_of_service = (
        latest_telemetry_df
        .filter(col("status") == "OUT_OF_SERVICE")
        .agg(
            countDistinct("ambulance_id")
            .alias("out_of_service_ambulances")
        )
        .collect()[0]["out_of_service_ambulances"]
    )

    print()
    print("[P7.7] KPI — Out-of-Service Ambulances")
    print(f"[P7.7] Out-of-service ambulances: {out_of_service}")

    return out_of_service


# ============================================================
# KPI 5 — HOSPITALS UNDER HIGH LOAD
# ============================================================

def calculate_hospitals_under_high_load(latest_hospital_df):

    high_load_statuses = [
        "HIGH_LOAD",
        "CRITICAL",
    ]

    high_load = (
        latest_hospital_df
        .filter(col("status").isin(high_load_statuses))
        .agg(
            countDistinct("hospital_id")
            .alias("hospitals_under_high_load")
        )
        .collect()[0]["hospitals_under_high_load"]
    )

    print()
    print("[P7.7] KPI — Hospitals Under High Load")
    print(f"[P7.7] Hospitals under high load: {high_load}")

    return high_load


# ============================================================
# KPI 6 — EMERGENCIES BY ZONE
# ============================================================

def calculate_emergencies_by_zone(emergency):

    by_zone = (
        emergency
        .groupBy("zone_id")
        .agg(
            countDistinct("incident_id")
            .alias("emergency_incident_count")
        )
        .orderBy(col("emergency_incident_count").desc())
    )

    print()
    print("[P7.7] KPI — Emergencies by Zone")
    print("[P7.7] Logical incident count by zone:")
    by_zone.show(truncate=False)

    return by_zone


# ============================================================
# KPI 7 — HOSPITAL EMERGENCY LOAD %
# ============================================================

def calculate_hospital_load(latest_hospital_df):

    hospital_load = (
        latest_hospital_df
        .withColumn(
            "emergency_beds_occupied",
            col("emergency_beds_total")
            - col("emergency_beds_available"),
        )
        .withColumn(
            "hospital_emergency_load_pct",
            when(
                col("emergency_beds_total") > 0,
                (
                    col("emergency_beds_occupied")
                    / col("emergency_beds_total")
                    * 100.0
                ),
            ),
        )
        .agg(
            avg("hospital_emergency_load_pct")
            .alias("average_hospital_emergency_load_pct")
        )
        .collect()[0]["average_hospital_emergency_load_pct"]
    )

    print()
    print("[P7.7] KPI — Hospital Load %")
    print(
        "[P7.7] Average emergency-bed load %: "
        f"{hospital_load:.2f}%"
    )

    return hospital_load


# ============================================================
# SUPPORTING KPI — ICU LOAD %
# ============================================================

def calculate_icu_load(latest_hospital_df):

    icu_load = (
        latest_hospital_df
        .withColumn(
            "icu_beds_occupied",
            col("icu_beds_total")
            - col("icu_beds_available"),
        )
        .withColumn(
            "icu_load_pct",
            when(
                col("icu_beds_total") > 0,
                (
                    col("icu_beds_occupied")
                    / col("icu_beds_total")
                    * 100.0
                ),
            ),
        )
        .agg(
            avg("icu_load_pct").alias("average_icu_load_pct")
        )
        .collect()[0]["average_icu_load_pct"]
    )

    print()
    print("[P7.7] Supporting Capacity Metric — ICU Load %")
    print(f"[P7.7] Average ICU load %: {icu_load:.2f}%")

    return icu_load


# ============================================================
# UNSUPPORTED KPI DOCUMENTATION
# ============================================================

def print_unsupported_kpis():

    unsupported = [
        (
            "Average Response Time",
            "Requires report-to-scene-arrival lifecycle timestamps.",
        ),
        (
            "SLA Breaches",
            "Requires eligible incident response durations and "
            "applicable SLA priority thresholds.",
        ),
        (
            "SLA Compliance %",
            "Requires SLA-met versus SLA-breached eligible incidents.",
        ),
        (
            "Event Processing Latency",
            "Requires processing_timestamp in the historical dataset.",
        ),
        (
            "Ambulance Utilization",
            "The current data does not provide reliable mission-duration "
            "or operational-time intervals required by the catalogue definition.",
        ),
        (
            "Dispatch Delay",
            "Requires distinct ambulance departure and dispatch timestamps.",
        ),
        (
            "Transport Time",
            "Requires patient pickup and hospital arrival timestamps.",
        ),
    ]

    print()
    print("=" * 70)
    print("[P7.7] UNSUPPORTED KPI ASSESSMENT")
    print("=" * 70)

    for name, reason in unsupported:
        print(f"[P7.7] {name}")
        print(f"[P7.7] Status: NOT COMPUTABLE FROM CURRENT DATA")
        print(f"[P7.7] Reason: {reason}")
        print()


# ============================================================
# VALIDATION
# ============================================================

def validate_kpis(
    latest_telemetry_df,
    latest_emergency_df,
    latest_hospital_df,
    active_emergencies,
    available_ambulances,
    ambulances_on_mission,
    out_of_service,
    hospitals_under_high_load,
    hospital_load_pct,
    icu_load_pct,
):

    print("=" * 70)
    print("[P7.7] KPI VALIDATION")
    print("=" * 70)

    ambulance_count = latest_telemetry_df.select(
        "ambulance_id"
    ).distinct().count()

    incident_count = latest_emergency_df.select(
        "incident_id"
    ).distinct().count()

    hospital_count = latest_hospital_df.select(
        "hospital_id"
    ).distinct().count()

    print(f"[P7.7] Distinct ambulances: {ambulance_count}")
    print(f"[P7.7] Distinct logical incidents: {incident_count}")
    print(f"[P7.7] Distinct hospitals: {hospital_count}")

    # --------------------------------------------------------
    # Fleet state reconciliation
    # --------------------------------------------------------

    fleet_state_total = (
        available_ambulances
        + ambulances_on_mission
        + out_of_service
    )

    if fleet_state_total > ambulance_count:
        raise RuntimeError(
            "[P7.7] FAIL | Fleet KPI states exceed distinct fleet size."
        )

    print(
        "[P7.7] PASS | Fleet-state KPI counts are within "
        "the observed fleet population."
    )

    # --------------------------------------------------------
    # Emergency validation
    # --------------------------------------------------------

    if active_emergencies > incident_count:
        raise RuntimeError(
            "[P7.7] FAIL | Active emergency count exceeds "
            "logical incident population."
        )

    print(
        "[P7.7] PASS | Active emergency KPI is within "
        "the observed incident population."
    )

    # --------------------------------------------------------
    # Hospital validation
    # --------------------------------------------------------

    if hospitals_under_high_load > hospital_count:
        raise RuntimeError(
            "[P7.7] FAIL | High-load hospital count exceeds "
            "hospital population."
        )

    print(
        "[P7.7] PASS | High-load hospital KPI is within "
        "the observed hospital population."
    )

    # --------------------------------------------------------
    # Percentage validation
    # --------------------------------------------------------

    for metric_name, value in [
        ("Hospital emergency load %", hospital_load_pct),
        ("ICU load %", icu_load_pct),
    ]:
        if value is None:
            raise RuntimeError(
                f"[P7.7] FAIL | {metric_name} returned NULL."
            )

        if value < 0 or value > 100:
            raise RuntimeError(
                f"[P7.7] FAIL | {metric_name} outside 0–100 range."
            )

    print(
        "[P7.7] PASS | Hospital and ICU percentage metrics "
        "are within valid 0–100 ranges."
    )

    print()
    print("[P7.7] ALL IMPLEMENTED KPI VALIDATIONS PASSED.")


# ============================================================
# MAIN
# ============================================================

def main():

    spark = None

    try:

        spark = create_spark_session()

        print("=" * 70)
        print("[P7.7] HISTORICAL KPI LAYER")
        print("=" * 70)
        print(f"[P7.7] Spark version: {spark.version}")
        print(f"[P7.7] HDFS base: {HDFS_BASE}")

        # ----------------------------------------------------
        # Load
        # ----------------------------------------------------

        telemetry, emergency, dispatch, hospital = load_sources(
            spark
        )

        # ----------------------------------------------------
        # Latest snapshots
        # ----------------------------------------------------

        print()
        print("[P7.7] Building latest entity snapshots.")

        latest_tel = latest_telemetry(telemetry)
        latest_em = latest_emergency(emergency)
        latest_hosp = latest_hospital(hospital)

        print(
            "[P7.7] Latest telemetry entities: "
            f"{latest_tel.count()}"
        )

        print(
            "[P7.7] Latest emergency entities: "
            f"{latest_em.count()}"
        )

        print(
            "[P7.7] Latest hospital entities: "
            f"{latest_hosp.count()}"
        )

        # ----------------------------------------------------
        # Calculate KPIs
        # ----------------------------------------------------

        active_emergencies = calculate_active_emergencies(
            latest_em
        )

        available_ambulances = calculate_available_ambulances(
            latest_tel
        )

        ambulances_on_mission = calculate_ambulances_on_mission(
            latest_tel
        )

        out_of_service = calculate_out_of_service(
            latest_tel
        )

        hospitals_under_high_load = (
            calculate_hospitals_under_high_load(
                latest_hosp
            )
        )

        emergencies_by_zone = calculate_emergencies_by_zone(
            emergency
        )

        hospital_load_pct = calculate_hospital_load(
            latest_hosp
        )

        icu_load_pct = calculate_icu_load(
            latest_hosp
        )

        # ----------------------------------------------------
        # KPI summary
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("[P7.7] IMPLEMENTED KPI SUMMARY")
        print("=" * 70)

        print(
            f"[P7.7] Active Emergencies: "
            f"{active_emergencies}"
        )

        print(
            f"[P7.7] Available Ambulances: "
            f"{available_ambulances}"
        )

        print(
            f"[P7.7] Ambulances On Mission: "
            f"{ambulances_on_mission}"
        )

        print(
            f"[P7.7] Out-of-Service Ambulances: "
            f"{out_of_service}"
        )

        print(
            f"[P7.7] Hospitals Under High Load: "
            f"{hospitals_under_high_load}"
        )

        print(
            f"[P7.7] Average Hospital Emergency Load: "
            f"{hospital_load_pct:.2f}%"
        )

        print(
            f"[P7.7] Average ICU Load: "
            f"{icu_load_pct:.2f}%"
        )

        # ----------------------------------------------------
        # Validate
        # ----------------------------------------------------

        validate_kpis(
            latest_tel,
            latest_em,
            latest_hosp,
            active_emergencies,
            available_ambulances,
            ambulances_on_mission,
            out_of_service,
            hospitals_under_high_load,
            hospital_load_pct,
            icu_load_pct,
        )

        # ----------------------------------------------------
        # Unsupported KPIs
        # ----------------------------------------------------

        print_unsupported_kpis()

        # ----------------------------------------------------
        # Final status
        # ----------------------------------------------------

        print("=" * 70)
        print("[P7.7] KPI LAYER EXECUTION COMPLETED SUCCESSFULLY")
        print("[P7.7] No source datasets were modified.")
        print("[P7.7] No KPI output has been written to HDFS yet.")
        print("=" * 70)

    except Exception as exc:

        print()
        print("=" * 70)
        print("[P7.7] KPI LAYER FAILED")
        print("=" * 70)
        print(f"[P7.7] Error: {exc}")
        raise

    finally:

        if spark is not None:

            print()
            print("[P7.7] Stopping Spark session.")
            spark.stop()
            print("[P7.7] Spark session stopped cleanly.")


if __name__ == "__main__":
    main()