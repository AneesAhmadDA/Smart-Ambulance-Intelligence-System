from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    sha2,
    coalesce,
    lit
)


# ============================================================
# PHASE 9
# Phase 7 Curated HDFS/Parquet -> PostgreSQL Warehouse
# ============================================================


# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------

POSTGRES_URL = (
    "jdbc:postgresql://ambulance-postgres:5432/ambulance"
)

POSTGRES_PROPERTIES = {
    "user": "ambulance",
    "password": "ambulance_password",
    "driver": "org.postgresql.Driver"
}

CURATED_BASE = (
    "hdfs://namenode:8020/data/curated"
)


# ------------------------------------------------------------
# Spark
# ------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Phase7HistoricalPostgreSQLLoader")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ------------------------------------------------------------
# PostgreSQL JDBC connection through Spark JVM
# ------------------------------------------------------------

jvm = spark._sc._gateway.jvm

connection = jvm.java.sql.DriverManager.getConnection(
    POSTGRES_URL,
    POSTGRES_PROPERTIES["user"],
    POSTGRES_PROPERTIES["password"]
)

statement = connection.createStatement()


# ------------------------------------------------------------
# Utility: deterministic SHA-256 record hash
# ------------------------------------------------------------

def add_record_hash(df, columns):

    hash_columns = [
        coalesce(
            col(column_name).cast("string"),
            lit("<NULL>")
        )
        for column_name in columns
    ]

    return df.withColumn(
        "record_hash",
        sha2(
            concat_ws("||", *hash_columns),
            256
        )
    )


# ------------------------------------------------------------
# Utility: truncate staging table
# ------------------------------------------------------------

def truncate_staging(table_name):

    print(f"Truncating {table_name}")

    statement.execute(
        f"TRUNCATE TABLE {table_name}"
    )


# ------------------------------------------------------------
# Utility: write Spark DataFrame to existing PostgreSQL table
# ------------------------------------------------------------

def write_staging(df, table_name):

    (
        df.write
        .mode("append")
        .jdbc(
            url=POSTGRES_URL,
            table=table_name,
            properties=POSTGRES_PROPERTIES
        )
    )

    print(f"Loaded staging table: {table_name}")


# ============================================================
# 1. EMERGENCY
# ============================================================

print("")
print("=" * 80)
print("1/5 - EMERGENCY ANALYTICS")
print("=" * 80)

truncate_staging("staging.phase7_emergency")

emergency = spark.read.parquet(
    f"{CURATED_BASE}/emergency_analytics"
)

emergency = emergency.select(
    col("incident_id"),
    col("emergency_event_id").alias("event_id"),
    col("event_timestamp"),
    col("incident_type"),
    col("severity"),
    col("incident_latitude").alias("latitude"),
    col("incident_longitude").alias("longitude"),
    col("zone_id"),
    col("emergency_status").alias("status"),
    col("ambulance_id"),
    col("dispatch_event_type"),
    col("priority").alias("dispatch_priority"),
    col("dispatch_center_id"),
    col("ambulance_speed_kmh").alias("speed_kmh"),
    col("fuel_level_pct"),
    col("engine_temperature_c"),
    col("battery_voltage"),
    col("ambulance_status"),
    col("ambulance_latitude"),
    col("ambulance_longitude")
)

emergency_hash_columns = [
    "incident_id",
    "event_id",
    "event_timestamp",
    "incident_type",
    "severity",
    "latitude",
    "longitude",
    "zone_id",
    "status",
    "ambulance_id",
    "dispatch_event_type",
    "dispatch_priority",
    "dispatch_center_id",
    "speed_kmh",
    "fuel_level_pct",
    "engine_temperature_c",
    "battery_voltage",
    "ambulance_status",
    "ambulance_latitude",
    "ambulance_longitude"
]

emergency = add_record_hash(
    emergency,
    emergency_hash_columns
)

emergency_count = emergency.count()

print(f"Source records: {emergency_count}")

write_staging(
    emergency,
    "staging.phase7_emergency"
)


# ============================================================
# 2. AMBULANCE
# ============================================================

print("")
print("=" * 80)
print("2/5 - AMBULANCE ANALYTICS")
print("=" * 80)

truncate_staging("staging.phase7_ambulance")

ambulance = spark.read.parquet(
    f"{CURATED_BASE}/ambulance_analytics"
)

ambulance = ambulance.select(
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
    "operational_state"
)

ambulance_hash_columns = [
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
    "operational_state"
]

ambulance = add_record_hash(
    ambulance,
    ambulance_hash_columns
)

ambulance_count = ambulance.count()

print(f"Source records: {ambulance_count}")

write_staging(
    ambulance,
    "staging.phase7_ambulance"
)


# ============================================================
# 3. HOSPITAL
# ============================================================

print("")
print("=" * 80)
print("3/5 - HOSPITAL ANALYTICS")
print("=" * 80)

truncate_staging("staging.phase7_hospital")

hospital = spark.read.parquet(
    f"{CURATED_BASE}/hospital_analytics"
)

hospital = hospital.select(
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
    "is_high_load"
)

hospital_hash_columns = [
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
    "is_high_load"
]

hospital = add_record_hash(
    hospital,
    hospital_hash_columns
)

hospital_count = hospital.count()

print(f"Source records: {hospital_count}")

write_staging(
    hospital,
    "staging.phase7_hospital"
)


# ============================================================
# 4. ZONE
# ============================================================

print("")
print("=" * 80)
print("4/5 - ZONE ANALYTICS")
print("=" * 80)

truncate_staging("staging.phase7_zone")

zone = spark.read.parquet(
    f"{CURATED_BASE}/zone_analytics"
)

zone = zone.select(
    "zone_id",
    "unique_incidents",
    "emergency_observations",
    "average_severity_rank",
    "low_severity_observations",
    "medium_severity_observations",
    "high_severity_observations",
    "critical_severity_observations"
)

zone_hash_columns = [
    "zone_id",
    "unique_incidents",
    "emergency_observations",
    "average_severity_rank",
    "low_severity_observations",
    "medium_severity_observations",
    "high_severity_observations",
    "critical_severity_observations"
]

zone = add_record_hash(
    zone,
    zone_hash_columns
)

zone_count = zone.count()

print(f"Source records: {zone_count}")

write_staging(
    zone,
    "staging.phase7_zone"
)


# ============================================================
# 5. KPI
# ============================================================

print("")
print("=" * 80)
print("5/5 - KPI SUMMARY")
print("=" * 80)

truncate_staging("staging.phase7_kpi")

kpi = spark.read.parquet(
    f"{CURATED_BASE}/kpi_summary"
)

kpi = kpi.select(
    "total_ambulances",
    "active_emergencies",
    "available_ambulances",
    "ambulances_on_mission",
    "out_of_service_ambulances",
    "hospitals_under_high_load",
    "average_hospital_emergency_load_pct",
    "average_icu_load_pct",
    "batch_generated_timestamp"
)

kpi_hash_columns = [
    "total_ambulances",
    "active_emergencies",
    "available_ambulances",
    "ambulances_on_mission",
    "out_of_service_ambulances",
    "hospitals_under_high_load",
    "average_hospital_emergency_load_pct",
    "average_icu_load_pct",
    "batch_generated_timestamp"
]

kpi = add_record_hash(
    kpi,
    kpi_hash_columns
)

kpi_count = kpi.count()

print(f"Source records: {kpi_count}")

write_staging(
    kpi,
    "staging.phase7_kpi"
)


# ============================================================
# CLOSE JDBC CONNECTION
# ============================================================

statement.close()
connection.close()

print("")
print("=" * 80)
print("PHASE 7 -> POSTGRESQL STAGING LOAD COMPLETE")
print("=" * 80)

print(f"Emergency : {emergency_count}")
print(f"Ambulance : {ambulance_count}")
print(f"Hospital  : {hospital_count}")
print(f"Zone      : {zone_count}")
print(f"KPI       : {kpi_count}")

spark.stop()