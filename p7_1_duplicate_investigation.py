from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, min, max, countDistinct

spark = (
    SparkSession.builder
    .appName("P7_1_Duplicate_Event_Investigation")
    .master("local[4]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://namenode:8020/data"

datasets = {
    "ambulance_telemetry": f"{BASE}/ambulance_telemetry",
    "emergency_events": f"{BASE}/emergency_events",
    "dispatch_events": f"{BASE}/dispatch_events",
    "hospital_capacity": f"{BASE}/hospital_capacity",
}

for name, path in datasets.items():

    print("\n" + "=" * 90)
    print(f"P7.1 DUPLICATE EVENT INVESTIGATION: {name}")
    print("=" * 90)

    df = spark.read.parquet(path)

    print("\nSample repeated event IDs:")
    repeated = (
        df.groupBy("event_id")
        .count()
        .filter(col("count") > 1)
        .orderBy("event_id")
        .limit(3)
        .select("event_id")
    )

    repeated_ids = [r["event_id"] for r in repeated.collect()]

    print(repeated_ids)

    for event_id in repeated_ids:

        print(f"\n--- EVENT ID: {event_id} ---")

        df.filter(col("event_id") == event_id) \
          .select(
              "event_id",
              "event_timestamp",
              "kafka_timestamp",
              "kafka_key",
              "partition",
              "offset"
          ) \
          .orderBy("event_timestamp", "offset") \
          .show(20, truncate=False)

        print("Distinct payload timestamps:")
        df.filter(col("event_id") == event_id).select(
            countDistinct("event_timestamp").alias("distinct_event_timestamps"),
            min("event_timestamp").alias("min_event_timestamp"),
            max("event_timestamp").alias("max_event_timestamp"),
            countDistinct("kafka_timestamp").alias("distinct_kafka_timestamps"),
            countDistinct("partition").alias("distinct_partitions"),
            countDistinct("offset").alias("distinct_offsets")
        ).show(truncate=False)

        payload_columns = [
            c for c in df.columns
            if c not in [
                "kafka_timestamp",
                "partition",
                "offset"
            ]
        ]

        print("Distinct business payload rows:")
        print(
            df.filter(col("event_id") == event_id)
              .select(payload_columns)
              .distinct()
              .count()
        )


print("\n" + "=" * 90)
print("P7.1 DUPLICATE INVESTIGATION COMPLETED")
print("=" * 90)

spark.stop()
