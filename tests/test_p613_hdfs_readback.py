from pyspark.sql import SparkSession


HDFS_BASE_PATH = "hdfs://namenode:8020/data"

OUTPUT_PATHS = {
    "telemetry": f"{HDFS_BASE_PATH}/ambulance_telemetry",
    "emergency": f"{HDFS_BASE_PATH}/emergency_events",
    "dispatch": f"{HDFS_BASE_PATH}/dispatch_events",
    "hospital": f"{HDFS_BASE_PATH}/hospital_capacity",
}


def validate_parquet(spark, name, path):
    print()
    print("=" * 80)
    print(f"P6.13 HDFS READ-BACK — {name.upper()}")
    print("=" * 80)

    df = spark.read.parquet(path)

    count = df.count()

    print(f"Records read from HDFS: {count}")

    if count == 0:
        raise AssertionError(
            f"{name}: HDFS Parquet contains no records"
        )

    print()
    print("Schema:")
    df.printSchema()

    print()
    print("Sample records:")
    df.show(5, truncate=False)

    print(
        f"{name.capitalize()} HDFS read-back validation: PASSED"
    )

    return count


def main():
    spark = (
        SparkSession.builder
        .appName("P613-HDFS-Readback-Validation")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 80)
    print("P6.13 HDFS PARQUET READ-BACK VALIDATION")
    print("=" * 80)

    counts = {}

    for name, path in OUTPUT_PATHS.items():
        counts[name] = validate_parquet(
            spark,
            name,
            path,
        )

    print()
    print("=" * 80)
    print("P6.13 READ-BACK SUMMARY")
    print("=" * 80)

    for name, count in counts.items():
        print(f"{name.capitalize():12} : {count} records")

    print()
    print("=" * 80)
    print("P6.13 HDFS PARQUET READ-BACK VALIDATION PASSED")
    print("=" * 80)

    spark.stop()


if __name__ == "__main__":
    main()