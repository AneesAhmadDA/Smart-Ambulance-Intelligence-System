from pyspark.sql.functions import col, from_json


def parse_kafka_json(kafka_df, schema):
    """
    Parse Kafka JSON event values into a structured Spark column.

    Expected Kafka input:
        key   -> binary
        value -> binary

    Processing:
        Kafka value
            ↓
        CAST(value AS STRING)
            ↓
        from_json(..., schema)
            ↓
        structured event
    """

    return (
        kafka_df
        .select(
            col("key").cast("string").alias("kafka_key"),
            col("value").cast("string").alias("kafka_value"),
            col("timestamp").alias("kafka_timestamp"),
            col("partition"),
            col("offset"),
        )
        .withColumn(
            "event",
            from_json(col("kafka_value"), schema)
        )
    )