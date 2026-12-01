from pyspark.sql.functions import col, to_date


def process_dispatch_stream(parsed_df):
    dispatch_df = parsed_df.select(
        col("kafka_key"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset"),
        col("event.event_id").alias("event_id"),
        col("event.event_timestamp").alias("event_timestamp"),
        col("event.incident_id").alias("incident_id"),
        col("event.ambulance_id").alias("ambulance_id"),
        col("event.event_type").alias("event_type"),
        col("event.priority").alias("priority"),
        col("event.dispatch_center_id").alias("dispatch_center_id"),
    )

    return dispatch_df.withColumn(
        "event_date",
        to_date(col("event_timestamp")),
    )


def validate_dispatch_record(df):
    return df.filter(
        col("event_id").isNotNull()
        & col("event_timestamp").isNotNull()
        & col("incident_id").isNotNull()
        & col("ambulance_id").isNotNull()
        & col("event_type").isNotNull()
        & col("priority").isNotNull()
        & col("dispatch_center_id").isNotNull()
    )