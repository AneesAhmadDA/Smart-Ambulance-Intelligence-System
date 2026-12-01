from pyspark.sql import SparkSession
from datetime import datetime


# ============================================================
# Phase 7 - P7.2
# Historical PySpark Batch Runtime
# ============================================================

APP_NAME = "AmbulanceHistoricalBatchRuntime"

SOURCE_PATHS = {
    "ambulance_telemetry": "hdfs://namenode:8020/data/ambulance_telemetry",
    "emergency_events": "hdfs://namenode:8020/data/emergency_events",
    "dispatch_events": "hdfs://namenode:8020/data/dispatch_events",
    "hospital_capacity": "hdfs://namenode:8020/data/hospital_capacity",
}


def log(message: str) -> None:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[P7.2][{timestamp}] {message}", flush=True)


def main() -> None:

    log("Starting historical PySpark batch runtime.")
    log(f"Application: {APP_NAME}")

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

        log("Spark session created successfully.")
        log(f"Spark version: {spark.version}")

        default_fs = (
            spark.sparkContext
            ._jsc
            .hadoopConfiguration()
            .get("fs.defaultFS")
        )

        log(f"Hadoop default filesystem: {default_fs}")

        if default_fs != "hdfs://namenode:8020":
            raise RuntimeError(
                "Unexpected Hadoop default filesystem: "
                f"{default_fs}"
            )

        log("HDFS configuration validated successfully.")

        # ----------------------------------------------------
        # Validate all Phase 6 Parquet source datasets
        # ----------------------------------------------------

        log("Validating Phase 6 HDFS Parquet source datasets.")

        for dataset_name, path in SOURCE_PATHS.items():

            log(
                f"Reading source dataset: "
                f"{dataset_name}"
            )

            df = spark.read.parquet(path)

            # Read the schema without modifying the source.
            columns = df.columns

            # Read one row only to prove the Parquet dataset
            # is physically readable.
            sample_count = df.limit(1).count()

            log(
                f"PASS | {dataset_name} | "
                f"Parquet readable | "
                f"columns={len(columns)} | "
                f"sample_rows={sample_count}"
            )

        log("All four Phase 6 Parquet datasets are readable.")

        log(
            "P7.2 batch runtime validation "
            "completed successfully."
        )

    finally:

        log("Stopping Spark session.")

        spark.stop()

        log("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()