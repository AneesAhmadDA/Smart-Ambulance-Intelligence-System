from pyspark.sql import SparkSession


# ============================================================
# P7.9 — HIVE INTEGRATION FOR CURATED ANALYTICAL LAYER
# ============================================================

HIVE_METASTORE_URI = "thrift://hive-metastore:9083"

CURATED_BASE = "hdfs://namenode:8020/data/curated"

TABLES = {
    "curated_emergency_analytics":
        f"{CURATED_BASE}/emergency_analytics",

    "curated_ambulance_analytics":
        f"{CURATED_BASE}/ambulance_analytics",

    "curated_hospital_analytics":
        f"{CURATED_BASE}/hospital_analytics",

    "curated_zone_analytics":
        f"{CURATED_BASE}/zone_analytics",

    "curated_kpi_summary":
        f"{CURATED_BASE}/kpi_summary",
}

EXPECTED_COUNTS = {
    "curated_emergency_analytics": 80,
    "curated_ambulance_analytics": 100,
    "curated_hospital_analytics": 20,
    "curated_zone_analytics": 4,
    "curated_kpi_summary": 1,
}


def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("P7.9_Hive_Curated_Integration")
        .master("local[4]")
        .config(
            "spark.hadoop.fs.defaultFS",
            "hdfs://namenode:8020"
        )
        .config(
            "hive.metastore.uris",
            HIVE_METASTORE_URI
        )
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def verify_curated_paths(spark):

    print("\n" + "=" * 70)
    print("[P7.9] VERIFYING CURATED HDFS DATASETS")
    print("=" * 70)

    for table_name, path in TABLES.items():

        print(f"\n[P7.9] Checking: {table_name}")
        print(f"[P7.9] Path: {path}")

        df = spark.read.parquet(path)

        row_count = df.count()

        print(f"[P7.9] Rows: {row_count}")
        print(f"[P7.9] Columns: {len(df.columns)}")

        if row_count == 0:
            raise RuntimeError(
                f"[P7.9] FAIL | Curated dataset is empty: {table_name}"
            )

        print("[P7.9] PASS | Curated dataset readable.")


def create_hive_tables(spark):

    print("\n" + "=" * 70)
    print("[P7.9] CREATING HIVE EXTERNAL TABLES")
    print("=" * 70)

    for table_name, path in TABLES.items():

        print(f"\n[P7.9] Table: {table_name}")
        print(f"[P7.9] Location: {path}")

        # Drop only the Hive metadata object.
        # The underlying Parquet data is NOT deleted.
        spark.sql(
            f"DROP TABLE IF EXISTS {table_name}"
        )

        create_sql = f"""
        CREATE EXTERNAL TABLE {table_name}
        USING PARQUET
        LOCATION '{path}'
        """

        spark.sql(create_sql)

        print(
            f"[P7.9] PASS | Hive table created: {table_name}"
        )


def validate_hive_tables(spark):

    print("\n" + "=" * 70)
    print("[P7.9] HIVE TABLE VALIDATION")
    print("=" * 70)

    tables = spark.sql("SHOW TABLES")

    curated_tables = {
        row.tableName
        for row in tables.collect()
        if row.tableName in TABLES
    }

    print("\n[P7.9] Curated Hive tables discovered:")

    for table_name in sorted(curated_tables):
        print(f"[P7.9]   {table_name}")

    if curated_tables != set(TABLES.keys()):

        missing = set(TABLES.keys()) - curated_tables

        raise RuntimeError(
            f"[P7.9] FAIL | Missing Hive tables: {sorted(missing)}"
        )

    print(
        "\n[P7.9] PASS | All five curated Hive tables exist."
    )

    # --------------------------------------------------------
    # Row-count validation
    # --------------------------------------------------------

    for table_name, expected_count in EXPECTED_COUNTS.items():

        actual_count = spark.sql(
            f"SELECT COUNT(*) AS cnt FROM {table_name}"
        ).first()["cnt"]

        print(
            f"[P7.9] {table_name}: "
            f"actual={actual_count}, expected={expected_count}"
        )

        if actual_count != expected_count:

            raise RuntimeError(
                f"[P7.9] FAIL | Row count mismatch for "
                f"{table_name}: "
                f"expected {expected_count}, "
                f"observed {actual_count}"
            )

        print(
            f"[P7.9] PASS | Row count validated: {table_name}"
        )

    # --------------------------------------------------------
    # Schema validation
    # --------------------------------------------------------

    print("\n" + "-" * 70)
    print("[P7.9] SCHEMA VALIDATION")
    print("-" * 70)

    for table_name, path in TABLES.items():

        parquet_df = spark.read.parquet(path)
        hive_df = spark.table(table_name)

        parquet_columns = parquet_df.columns
        hive_columns = hive_df.columns

        print(f"\n[P7.9] {table_name}")
        print(f"[P7.9] Parquet columns: {len(parquet_columns)}")
        print(f"[P7.9] Hive columns:    {len(hive_columns)}")

        if parquet_columns != hive_columns:

            raise RuntimeError(
                f"[P7.9] FAIL | Schema column order/name mismatch "
                f"for {table_name}"
            )

        print(
            f"[P7.9] PASS | Hive schema matches Parquet schema."
        )

    # --------------------------------------------------------
    # Location validation
    # --------------------------------------------------------

    print("\n" + "-" * 70)
    print("[P7.9] LOCATION VALIDATION")
    print("-" * 70)

    for table_name, expected_path in TABLES.items():

        details = spark.sql(
            f"DESCRIBE EXTENDED {table_name}"
        )

        location_rows = (
            details
            .filter(details.col_name == "Location")
            .collect()
        )

        if not location_rows:

            raise RuntimeError(
                f"[P7.9] FAIL | Location not found for {table_name}"
            )

        actual_location = location_rows[0].data_type

        # Spark may normalize the URI slightly, so compare
        # the expected HDFS path as a substring.
        if expected_path not in actual_location:

            raise RuntimeError(
                f"[P7.9] FAIL | Location mismatch for "
                f"{table_name}\n"
                f"Expected: {expected_path}\n"
                f"Observed: {actual_location}"
            )

        print(
            f"[P7.9] PASS | Location validated: {table_name}"
        )

    # --------------------------------------------------------
    # Sample query validation
    # --------------------------------------------------------

    print("\n" + "-" * 70)
    print("[P7.9] SAMPLE QUERY VALIDATION")
    print("-" * 70)

    for table_name in TABLES:

        print(f"\n[P7.9] SELECT * FROM {table_name} LIMIT 3")

        spark.sql(
            f"SELECT * FROM {table_name} LIMIT 3"
        ).show(3, truncate=False)

        print(
            f"[P7.9] PASS | Sample query succeeded: {table_name}"
        )


def print_final_summary():

    print("\n" + "=" * 70)
    print("[P7.9] HIVE INTEGRATION COMPLETED SUCCESSFULLY")
    print("=" * 70)

    print("\n[P7.9] Hive curated tables:")

    for table_name, path in TABLES.items():

        print(f"[P7.9] {table_name}")
        print(f"[P7.9]   LOCATION: {path}")

    print("\n[P7.9] Expected row counts:")

    for table_name, count in EXPECTED_COUNTS.items():

        print(
            f"[P7.9] {table_name}: {count}"
        )

    print("\n[P7.9] Phase 6 source datasets were NOT modified.")
    print("[P7.9] Underlying curated Parquet data was NOT duplicated.")
    print("[P7.9] Hive tables reference the existing curated HDFS data.")
    print("=" * 70)


def main():

    print("\n" + "=" * 70)
    print("[P7.9] HIVE INTEGRATION")
    print("=" * 70)

    spark = None

    try:

        spark = create_spark_session()

        print(
            f"[P7.9] Spark version: {spark.version}"
        )

        print(
            f"[P7.9] Hive Metastore: {HIVE_METASTORE_URI}"
        )

        print(
            f"[P7.9] Curated base: {CURATED_BASE}"
        )

        verify_curated_paths(spark)

        create_hive_tables(spark)

        validate_hive_tables(spark)

        print_final_summary()

    except Exception as exc:

        print("\n" + "=" * 70)
        print("[P7.9] HIVE INTEGRATION FAILED")
        print("=" * 70)

        print(f"[P7.9] Error: {exc}")

        raise

    finally:

        if spark is not None:

            print("\n[P7.9] Stopping Spark session.")

            spark.stop()

            print(
                "[P7.9] Spark session stopped cleanly."
            )


if __name__ == "__main__":
    main()