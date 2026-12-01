from pyspark.sql.functions import col, to_date


def process_telemetry_stream(parsed_df):
    telemetry_df = parsed_df.select(
        col("kafka_key"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset"),
        col("event.event_id").alias("event_id"),
        col("event.event_timestamp").alias("event_timestamp"),
        col("event.ambulance_id").alias("ambulance_id"),
        col("event.latitude").alias("latitude"),
        col("event.longitude").alias("longitude"),
        col("event.speed_kmh").alias("speed_kmh"),
        col("event.heading").alias("heading"),
        col("event.fuel_level_pct").alias("fuel_level_pct"),
        col("event.engine_temperature_c").alias("engine_temperature_c"),
        col("event.battery_voltage").alias("battery_voltage"),
        col("event.status").alias("status"),
    )

    return telemetry_df.withColumn(
        "event_date",
        to_date(col("event_timestamp")),
    )


def validate_telemetry_record(df):
    return df.filter(
        col("event_id").isNotNull()
        & col("event_timestamp").isNotNull()
        & col("ambulance_id").isNotNull()
        & col("latitude").isNotNull()
        & col("longitude").isNotNull()
        & col("speed_kmh").isNotNull()
        & col("heading").isNotNull()
        & col("fuel_level_pct").isNotNull()
        & col("engine_temperature_c").isNotNull()
        & col("battery_voltage").isNotNull()
        & col("status").isNotNull()
        & col("latitude").between(-90.0, 90.0)
        & col("longitude").between(-180.0, 180.0)
        & col("speed_kmh").between(0.0, 300.0)
        & col("heading").between(0.0, 360.0)
        & col("fuel_level_pct").between(0.0, 100.0)
        & col("battery_voltage").between(0.0, 24.0)
    )
