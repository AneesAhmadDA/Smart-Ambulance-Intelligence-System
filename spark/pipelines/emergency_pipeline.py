from pyspark.sql.functions import col, to_date


def process_emergency_stream(parsed_df):
    emergency_df = parsed_df.select(
        col("kafka_key"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset"),
        col("event.event_id").alias("event_id"),
        col("event.event_timestamp").alias("event_timestamp"),
        col("event.incident_id").alias("incident_id"),
        col("event.incident_type").alias("incident_type"),
        col("event.severity").alias("severity"),
        col("event.latitude").alias("latitude"),
        col("event.longitude").alias("longitude"),
        col("event.zone_id").alias("zone_id"),
        col("event.status").alias("status"),
    )

    return emergency_df.withColumn(
        "event_date",
        to_date(col("event_timestamp")),
    )


def validate_emergency_record(df):
    return df.filter(
        col("event_id").isNotNull()
        & col("event_timestamp").isNotNull()
        & col("incident_id").isNotNull()
        & col("incident_type").isNotNull()
        & col("severity").isNotNull()
        & col("latitude").isNotNull()
        & col("longitude").isNotNull()
        & col("zone_id").isNotNull()
        & col("status").isNotNull()
        & col("latitude").between(-90.0, 90.0)
        & col("longitude").between(-180.0, 180.0)
    )