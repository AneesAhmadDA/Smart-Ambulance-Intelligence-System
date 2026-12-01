from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number


POSTGRES_URL = "jdbc:postgresql://ambulance-postgres:5432/ambulance"

POSTGRES_PROPERTIES = {
    "user": "ambulance",
    "password": "ambulance_password",
    "driver": "org.postgresql.Driver",
}


# ============================================================
# PostgreSQL SQL Executor
# ============================================================

def _execute_sql(sql: str) -> None:
    spark = SparkSession.getActiveSession()

    if spark is None:
        raise RuntimeError("Active SparkSession not found.")

    jvm = spark.sparkContext._jvm

    connection = jvm.java.sql.DriverManager.getConnection(
        POSTGRES_URL,
        POSTGRES_PROPERTIES["user"],
        POSTGRES_PROPERTIES["password"],
    )

    statement = None

    try:
        statement = connection.createStatement()
        statement.execute(sql)

    finally:
        if statement is not None:
            statement.close()

        connection.close()


# ============================================================
# Keep latest record per business key inside one micro-batch
# ============================================================

def _latest_per_key(
    df: DataFrame,
    key_column: str,
) -> DataFrame:

    window_spec = (
        Window
        .partitionBy(key_column)
        .orderBy(col("event_timestamp").desc())
    )

    return (
        df
        .withColumn("_row_number", row_number().over(window_spec))
        .filter(col("_row_number") == 1)
        .drop("_row_number")
    )


# ============================================================
# Ambulance Current
# ============================================================

def write_ambulance_current(
    batch_df: DataFrame,
    batch_id: int,
) -> None:

    if batch_df.isEmpty():
        return

    df = batch_df.select(
        "ambulance_id",
        "event_timestamp",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "fuel_level_pct",
        "engine_temperature_c",
        "battery_voltage",
        "status",
    )

    # --------------------------------------------------------
    # IMPORTANT:
    # Multiple telemetry events for the same ambulance can
    # exist in one Spark micro-batch.
    #
    # Keep only the latest observation.
    # --------------------------------------------------------

    df = _latest_per_key(
        df,
        "ambulance_id",
    )

    staging_table = "staging.streaming_ambulance_current"

    _execute_sql(
        f"TRUNCATE TABLE {staging_table}"
    )

    (
        df.write
        .mode("append")
        .jdbc(
            url=POSTGRES_URL,
            table=staging_table,
            properties=POSTGRES_PROPERTIES,
        )
    )

    _execute_sql(
        """
        INSERT INTO operational.ambulance_current (
            ambulance_id,
            event_timestamp,
            latitude,
            longitude,
            speed_kmh,
            heading,
            fuel_level_pct,
            engine_temperature_c,
            battery_voltage,
            status,
            updated_at
        )
        SELECT
            ambulance_id,
            event_timestamp,
            latitude,
            longitude,
            speed_kmh,
            heading,
            fuel_level_pct,
            engine_temperature_c,
            battery_voltage,
            status,
            CURRENT_TIMESTAMP
        FROM staging.streaming_ambulance_current

        ON CONFLICT (ambulance_id)

        DO UPDATE SET
            event_timestamp = EXCLUDED.event_timestamp,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            speed_kmh = EXCLUDED.speed_kmh,
            heading = EXCLUDED.heading,
            fuel_level_pct = EXCLUDED.fuel_level_pct,
            engine_temperature_c = EXCLUDED.engine_temperature_c,
            battery_voltage = EXCLUDED.battery_voltage,
            status = EXCLUDED.status,
            updated_at = CURRENT_TIMESTAMP

        WHERE EXCLUDED.event_timestamp
              >= operational.ambulance_current.event_timestamp;

        TRUNCATE TABLE staging.streaming_ambulance_current;
        """
    )

    print(
        f"[POSTGRES] ambulance_current "
        f"batch_id={batch_id} "
        f"records={df.count()}"
    )


# ============================================================
# Emergency Current
# ============================================================

def write_emergency_current(
    batch_df: DataFrame,
    batch_id: int,
) -> None:

    if batch_df.isEmpty():
        return

    df = batch_df.select(
        "event_id",
        "event_timestamp",
        "incident_id",
        "incident_type",
        "severity",
        "latitude",
        "longitude",
        "zone_id",
        "status",
    )

    # Keep latest emergency observation per incident.
    df = _latest_per_key(
        df,
        "incident_id",
    )

    staging_table = "staging.streaming_emergency_current"

    _execute_sql(
        f"TRUNCATE TABLE {staging_table}"
    )

    (
        df.write
        .mode("append")
        .jdbc(
            url=POSTGRES_URL,
            table=staging_table,
            properties=POSTGRES_PROPERTIES,
        )
    )

    _execute_sql(
        """
        INSERT INTO operational.emergency_current (
            incident_id,
            event_id,
            event_timestamp,
            incident_type,
            severity,
            latitude,
            longitude,
            zone_id,
            status,
            updated_at
        )
        SELECT
            incident_id,
            event_id,
            event_timestamp,
            incident_type,
            severity,
            latitude,
            longitude,
            zone_id,
            status,
            CURRENT_TIMESTAMP
        FROM staging.streaming_emergency_current

        ON CONFLICT (incident_id)

        DO UPDATE SET
            event_id = EXCLUDED.event_id,
            event_timestamp = EXCLUDED.event_timestamp,
            incident_type = EXCLUDED.incident_type,
            severity = EXCLUDED.severity,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            zone_id = EXCLUDED.zone_id,
            status = EXCLUDED.status,
            updated_at = CURRENT_TIMESTAMP

        WHERE EXCLUDED.event_timestamp
              >= operational.emergency_current.event_timestamp;

        TRUNCATE TABLE staging.streaming_emergency_current;
        """
    )

    print(
        f"[POSTGRES] emergency_current "
        f"batch_id={batch_id} "
        f"records={df.count()}"
    )


# ============================================================
# Dispatch Current
# ============================================================

def write_dispatch_current(
    batch_df: DataFrame,
    batch_id: int,
) -> None:

    if batch_df.isEmpty():
        return

    df = batch_df.select(
        "event_id",
        "event_timestamp",
        "incident_id",
        "ambulance_id",
        "event_type",
        "priority",
        "dispatch_center_id",
    )

    # Multiple dispatch events for the same incident can exist
    # inside one micro-batch.
    #
    # Keep the latest dispatch observation.
    df = _latest_per_key(
        df,
        "incident_id",
    )

    staging_table = "staging.streaming_dispatch_current"

    _execute_sql(
        f"TRUNCATE TABLE {staging_table}"
    )

    (
        df.write
        .mode("append")
        .jdbc(
            url=POSTGRES_URL,
            table=staging_table,
            properties=POSTGRES_PROPERTIES,
        )
    )

    _execute_sql(
        """
        INSERT INTO operational.emergency_current (
            incident_id,
            event_id,
            event_timestamp,
            ambulance_id,
            dispatch_event_type,
            dispatch_priority,
            dispatch_center_id,
            updated_at
        )
        SELECT
            incident_id,
            event_id,
            event_timestamp,
            ambulance_id,
            event_type,
            priority,
            dispatch_center_id,
            CURRENT_TIMESTAMP
        FROM staging.streaming_dispatch_current

        ON CONFLICT (incident_id)

        DO UPDATE SET
            event_id = EXCLUDED.event_id,
            ambulance_id = EXCLUDED.ambulance_id,
            dispatch_event_type = EXCLUDED.dispatch_event_type,
            dispatch_priority = EXCLUDED.dispatch_priority,
            dispatch_center_id = EXCLUDED.dispatch_center_id,
            updated_at = CURRENT_TIMESTAMP

        WHERE EXCLUDED.event_timestamp
              >= operational.emergency_current.event_timestamp;

        TRUNCATE TABLE staging.streaming_dispatch_current;
        """
    )

    print(
        f"[POSTGRES] emergency_current dispatch "
        f"batch_id={batch_id} "
        f"records={df.count()}"
    )


# ============================================================
# Hospital Current
# ============================================================

def write_hospital_current(
    batch_df: DataFrame,
    batch_id: int,
) -> None:

    if batch_df.isEmpty():
        return

    df = batch_df.select(
        "event_id",
        "event_timestamp",
        "hospital_id",
        "emergency_beds_total",
        "emergency_beds_available",
        "icu_beds_total",
        "icu_beds_available",
        "status",
    )

    # Multiple hospital observations can exist for the same
    # hospital inside one micro-batch.
    #
    # Keep the latest observation.
    df = _latest_per_key(
        df,
        "hospital_id",
    )

    staging_table = "staging.streaming_hospital_current"

    _execute_sql(
        f"TRUNCATE TABLE {staging_table}"
    )

    (
        df.write
        .mode("append")
        .jdbc(
            url=POSTGRES_URL,
            table=staging_table,
            properties=POSTGRES_PROPERTIES,
        )
    )

    _execute_sql(
        """
        INSERT INTO operational.hospital_current (
            hospital_id,
            event_timestamp,
            emergency_beds_total,
            emergency_beds_available,
            emergency_beds_occupied,
            emergency_utilization_pct,
            emergency_availability_pct,
            icu_beds_total,
            icu_beds_available,
            icu_beds_occupied,
            icu_utilization_pct,
            icu_availability_pct,
            status,
            updated_at
        )
        SELECT
            hospital_id,
            event_timestamp,
            emergency_beds_total,
            emergency_beds_available,

            emergency_beds_total
                - emergency_beds_available,

            CASE
                WHEN emergency_beds_total > 0
                THEN
                    (
                        emergency_beds_total
                        - emergency_beds_available
                    ) * 100.0
                    / emergency_beds_total
                ELSE 0
            END,

            CASE
                WHEN emergency_beds_total > 0
                THEN
                    emergency_beds_available * 100.0
                    / emergency_beds_total
                ELSE 0
            END,

            icu_beds_total,
            icu_beds_available,

            icu_beds_total
                - icu_beds_available,

            CASE
                WHEN icu_beds_total > 0
                THEN
                    (
                        icu_beds_total
                        - icu_beds_available
                    ) * 100.0
                    / icu_beds_total
                ELSE 0
            END,

            CASE
                WHEN icu_beds_total > 0
                THEN
                    icu_beds_available * 100.0
                    / icu_beds_total
                ELSE 0
            END,

            status,
            CURRENT_TIMESTAMP

        FROM staging.streaming_hospital_current

        ON CONFLICT (hospital_id)

        DO UPDATE SET
            event_timestamp = EXCLUDED.event_timestamp,
            emergency_beds_total = EXCLUDED.emergency_beds_total,
            emergency_beds_available = EXCLUDED.emergency_beds_available,
            emergency_beds_occupied = EXCLUDED.emergency_beds_occupied,
            emergency_utilization_pct = EXCLUDED.emergency_utilization_pct,
            emergency_availability_pct = EXCLUDED.emergency_availability_pct,
            icu_beds_total = EXCLUDED.icu_beds_total,
            icu_beds_available = EXCLUDED.icu_beds_available,
            icu_beds_occupied = EXCLUDED.icu_beds_occupied,
            icu_utilization_pct = EXCLUDED.icu_utilization_pct,
            icu_availability_pct = EXCLUDED.icu_availability_pct,
            status = EXCLUDED.status,
            updated_at = CURRENT_TIMESTAMP

        WHERE EXCLUDED.event_timestamp
              >= operational.hospital_current.event_timestamp;

        TRUNCATE TABLE staging.streaming_hospital_current;
        """
    )

    print(
        f"[POSTGRES] hospital_current "
        f"batch_id={batch_id} "
        f"records={df.count()}"
    )

