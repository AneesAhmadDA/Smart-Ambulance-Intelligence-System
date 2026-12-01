from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    min,
    max,
    sum,
    when,
    lit
)

spark = (
    SparkSession.builder
    .appName("P7_1_Data_Architecture_Assessment")
    .master("local[4]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://namenode:8020/data"

PATHS = {
    "ambulance_telemetry": f"{BASE}/ambulance_telemetry",
    "emergency_events": f"{BASE}/emergency_events",
    "dispatch_events": f"{BASE}/dispatch_events",
    "hospital_capacity": f"{BASE}/hospital_capacity",
}

print("\n" + "=" * 90)
print("P7.1 — HISTORICAL DATA & ARCHITECTURE ASSESSMENT")
print("=" * 90)

datasets = {}

for name, path in PATHS.items():
    print(f"\n[LOAD] {name}")
    print(f"       {path}")

    df = spark.read.parquet(path)
    datasets[name] = df

    print(f"       Records: {df.count()}")
    print("       Schema:")
    df.printSchema()


def print_section(title):
    print("\n" + "-" * 90)
    print(title)
    print("-" * 90)


def profile_dataset(name, df, categorical_columns=None, numeric_columns=None):
    print_section(f"DATASET PROFILE: {name}")

    total = df.count()
    print(f"Total records: {total}")

    print("\nEvent timestamp range:")
    df.select(
        min("event_timestamp").alias("min_event_timestamp"),
        max("event_timestamp").alias("max_event_timestamp")
    ).show(truncate=False)

    print("\nEvent-date range:")
    if "event_date" in df.columns:
        df.select(
            min("event_date").alias("min_event_date"),
            max("event_date").alias("max_event_date")
        ).show(truncate=False)

    print("\nNull counts:")
    null_exprs = [
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ]
    df.select(null_exprs).show(truncate=False)

    if "event_id" in df.columns:
        print("\nEvent ID uniqueness:")
        event_id_stats = df.select(
            count("*").alias("records"),
            countDistinct("event_id").alias("distinct_event_ids")
        )
        event_id_stats.show()

        duplicate_count = (
            df.groupBy("event_id")
            .count()
            .filter(col("count") > 1)
            .count()
        )

        print(f"Event IDs appearing more than once: {duplicate_count}")

    if categorical_columns:
        for c in categorical_columns:
            if c in df.columns:
                print(f"\nDistinct values: {c}")
                (
                    df.groupBy(c)
                    .count()
                    .orderBy(c)
                    .show(100, truncate=False)
                )

    if numeric_columns:
        for c in numeric_columns:
            if c in df.columns:
                print(f"\nNumeric range: {c}")
                df.select(
                    min(c).alias("min"),
                    max(c).alias("max"),
                    count(c).alias("non_null_count")
                ).show(truncate=False)


profile_dataset(
    "ambulance_telemetry",
    datasets["ambulance_telemetry"],
    categorical_columns=["ambulance_id", "status"],
    numeric_columns=[
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "fuel_level_pct",
        "engine_temperature_c",
        "battery_voltage"
    ]
)

profile_dataset(
    "emergency_events",
    datasets["emergency_events"],
    categorical_columns=[
        "incident_id",
        "incident_type",
        "severity",
        "zone_id",
        "status"
    ],
    numeric_columns=[
        "latitude",
        "longitude"
    ]
)

profile_dataset(
    "dispatch_events",
    datasets["dispatch_events"],
    categorical_columns=[
        "incident_id",
        "ambulance_id",
        "event_type",
        "priority",
        "dispatch_center_id"
    ],
    numeric_columns=[]
)

profile_dataset(
    "hospital_capacity",
    datasets["hospital_capacity"],
    categorical_columns=[
        "hospital_id",
        "status"
    ],
    numeric_columns=[
        "emergency_beds_total",
        "emergency_beds_available",
        "icu_beds_total",
        "icu_beds_available"
    ]
)


# -------------------------------------------------------------------------
# DATE COVERAGE
# -------------------------------------------------------------------------

print_section("DATE COVERAGE BY DATASET")

for name, df in datasets.items():
    print(f"\n{name}")
    (
        df.groupBy("event_date")
        .count()
        .orderBy("event_date")
        .show(100, truncate=False)
    )


# -------------------------------------------------------------------------
# RELATIONSHIP PROFILING
# -------------------------------------------------------------------------

print_section("RELATIONSHIP PROFILE")

telemetry = datasets["ambulance_telemetry"]
emergency = datasets["emergency_events"]
dispatch = datasets["dispatch_events"]
hospital = datasets["hospital_capacity"]


print("\nDistinct key counts:")

print(
    "Telemetry ambulance IDs:",
    telemetry.select("ambulance_id").distinct().count()
)

print(
    "Emergency incident IDs:",
    emergency.select("incident_id").distinct().count()
)

print(
    "Dispatch incident IDs:",
    dispatch.select("incident_id").distinct().count()
)

print(
    "Dispatch ambulance IDs:",
    dispatch.select("ambulance_id").distinct().count()
)

print(
    "Dispatch center IDs:",
    dispatch.select("dispatch_center_id").distinct().count()
)

print(
    "Hospital IDs:",
    hospital.select("hospital_id").distinct().count()
)


print("\nDispatch → Emergency incident coverage:")

dispatch_incidents = dispatch.select("incident_id").distinct()
emergency_incidents = emergency.select("incident_id").distinct()

dispatch_total = dispatch_incidents.count()

dispatch_matched = (
    dispatch_incidents
    .join(
        emergency_incidents,
        on="incident_id",
        how="inner"
    )
    .count()
)

dispatch_unmatched = dispatch_total - dispatch_matched

print(f"Distinct dispatch incidents: {dispatch_total}")
print(f"Matched to emergency events: {dispatch_matched}")
print(f"Unmatched dispatch incidents: {dispatch_unmatched}")


print("\nDispatch → Telemetry ambulance coverage:")

dispatch_ambulances = dispatch.select("ambulance_id").distinct()
telemetry_ambulances = telemetry.select("ambulance_id").distinct()

dispatch_ambulance_total = dispatch_ambulances.count()

dispatch_ambulance_matched = (
    dispatch_ambulances
    .join(
        telemetry_ambulances,
        on="ambulance_id",
        how="inner"
    )
    .count()
)

dispatch_ambulance_unmatched = (
    dispatch_ambulance_total - dispatch_ambulance_matched
)

print(f"Distinct dispatch ambulances: {dispatch_ambulance_total}")
print(f"Matched to telemetry: {dispatch_ambulance_matched}")
print(f"Unmatched dispatch ambulances: {dispatch_ambulance_unmatched}")


# -------------------------------------------------------------------------
# EVENT CARDINALITY
# -------------------------------------------------------------------------

print_section("EVENT CARDINALITY")

print("Emergency records per incident:")
(
    emergency
    .groupBy("incident_id")
    .count()
    .orderBy(col("count").desc(), col("incident_id"))
    .show(100, truncate=False)
)

print("Dispatch records per incident:")
(
    dispatch
    .groupBy("incident_id")
    .count()
    .orderBy(col("count").desc(), col("incident_id"))
    .show(100, truncate=False)
)

print("Telemetry records per ambulance:")
(
    telemetry
    .groupBy("ambulance_id")
    .count()
    .orderBy(col("count").desc(), col("ambulance_id"))
    .show(100, truncate=False)
)

print("Hospital capacity records per hospital:")
(
    hospital
    .groupBy("hospital_id")
    .count()
    .orderBy(col("count").desc(), col("hospital_id"))
    .show(100, truncate=False)
)


# -------------------------------------------------------------------------
# BUSINESS-RELEVANT DISTRIBUTIONS
# -------------------------------------------------------------------------

print_section("BUSINESS-RELEVANT DISTRIBUTIONS")

print("\nEmergency severity:")
emergency.groupBy("severity").count().orderBy("severity").show(100, truncate=False)

print("\nEmergency incident type:")
emergency.groupBy("incident_type").count().orderBy("incident_type").show(100, truncate=False)

print("\nEmergency status:")
emergency.groupBy("status").count().orderBy("status").show(100, truncate=False)

print("\nDispatch event type:")
dispatch.groupBy("event_type").count().orderBy("event_type").show(100, truncate=False)

print("\nDispatch priority:")
dispatch.groupBy("priority").count().orderBy("priority").show(100, truncate=False)

print("\nHospital status:")
hospital.groupBy("status").count().orderBy("status").show(100, truncate=False)

print("\nTelemetry status:")
telemetry.groupBy("status").count().orderBy("status").show(100, truncate=False)


# -------------------------------------------------------------------------
# RANGE / BUSINESS VALIDATION
# -------------------------------------------------------------------------

print_section("BUSINESS RANGE CHECKS")

print("\nTelemetry geographic range:")
telemetry.select(
    min("latitude").alias("min_latitude"),
    max("latitude").alias("max_latitude"),
    min("longitude").alias("min_longitude"),
    max("longitude").alias("max_longitude")
).show(truncate=False)

print("\nEmergency geographic range:")
emergency.select(
    min("latitude").alias("min_latitude"),
    max("latitude").alias("max_latitude"),
    min("longitude").alias("min_longitude"),
    max("longitude").alias("max_longitude")
).show(truncate=False)

print("\nHospital bed ranges:")
hospital.select(
    min("emergency_beds_total").alias("min_emergency_total"),
    max("emergency_beds_total").alias("max_emergency_total"),
    min("emergency_beds_available").alias("min_emergency_available"),
    max("emergency_beds_available").alias("max_emergency_available"),
    min("icu_beds_total").alias("min_icu_total"),
    max("icu_beds_total").alias("max_icu_total"),
    min("icu_beds_available").alias("min_icu_available"),
    max("icu_beds_available").alias("max_icu_available")
).show(truncate=False)


# -------------------------------------------------------------------------
# FINAL SUMMARY
# -------------------------------------------------------------------------

print_section("P7.1 ASSESSMENT SUMMARY")

for name, df in datasets.items():
    print(
        f"{name}: "
        f"{df.count()} records, "
        f"{df.select('event_timestamp').agg(min('event_timestamp')).first()[0]} "
        f"to "
        f"{df.select('event_timestamp').agg(max('event_timestamp')).first()[0]}"
    )

print("\nP7.1 profiling completed successfully.")
print("No source datasets were modified.")
print("No curated datasets were created.")
print("No Phase 6 source paths were overwritten.")

spark.stop()
