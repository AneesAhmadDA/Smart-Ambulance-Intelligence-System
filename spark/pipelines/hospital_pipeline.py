from pyspark.sql.functions import col, to_date


def process_hospital_stream(parsed_df):
    hospital_df = parsed_df.select(
        col("kafka_key"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset"),
        col("event.event_id").alias("event_id"),
        col("event.event_timestamp").alias("event_timestamp"),
        col("event.hospital_id").alias("hospital_id"),
        col("event.emergency_beds_total").alias("emergency_beds_total"),
        col("event.emergency_beds_available").alias("emergency_beds_available"),
        col("event.icu_beds_total").alias("icu_beds_total"),
        col("event.icu_beds_available").alias("icu_beds_available"),
        col("event.status").alias("status"),
    )

    return hospital_df.withColumn(
        "event_date",
        to_date(col("event_timestamp")),
    )


def validate_hospital_record(df):
    return df.filter(
        col("event_id").isNotNull()
        & col("event_timestamp").isNotNull()
        & col("hospital_id").isNotNull()
        & col("emergency_beds_total").isNotNull()
        & col("emergency_beds_available").isNotNull()
        & col("icu_beds_total").isNotNull()
        & col("icu_beds_available").isNotNull()
        & col("status").isNotNull()
        & (col("emergency_beds_total") >= 0)
        & (col("emergency_beds_available") >= 0)
        & (
            col("emergency_beds_available")
            <= col("emergency_beds_total")
        )
        & (col("icu_beds_total") >= 0)
        & (col("icu_beds_available") <= col("icu_beds_total"))
    )