from pyspark.sql import SparkSession


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

HDFS_BASE = "hdfs://namenode:8020"

CHECKPOINT_BASE = f"{HDFS_BASE}/data/spark_checkpoints"

OUTPUT_BASE = f"{HDFS_BASE}/data/p614_recovery_test"


STREAMS = {
    "telemetry": {
        "topic": "ambulance-telemetry",
        "checkpoint": f"{CHECKPOINT_BASE}/telemetry",
        "output": f"{OUTPUT_BASE}/ambulance_telemetry",
    },
    "emergency": {
        "topic": "emergency-events",
        "checkpoint": f"{CHECKPOINT_BASE}/emergency",
        "output": f"{OUTPUT_BASE}/emergency_events",
    },
    "dispatch": {
        "topic": "dispatch-events",
        "checkpoint": f"{CHECKPOINT_BASE}/dispatch",
        "output": f"{OUTPUT_BASE}/dispatch_events",
    },
    "hospital": {
        "topic": "hospital-capacity",
        "checkpoint": f"{CHECKPOINT_BASE}/hospital",
        "output": f"{OUTPUT_BASE}/hospital_capacity",
    },
}


def create_stream(spark, name, config):

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option(
            "subscribe",
            config["topic"],
        )
        .option(
            "startingOffsets",
            "earliest",
        )
        .option(
            "failOnDataLoss",
            "false",
        )
        .load()
    )

    processed_df = kafka_df.selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS kafka_value",
        "timestamp AS kafka_timestamp",
        "partition",
        "offset",
    )

    query = (
        processed_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "path",
            config["output"],
        )
        .option(
            "checkpointLocation",
            config["checkpoint"],
        )
        .trigger(
            availableNow=True
        )
        .start()
    )

    return query


def main():

    spark = (
        SparkSession.builder
        .appName("P614-Checkpoint-Recovery")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print()
    print("=" * 80)
    print("P6.14 CHECKPOINT RECOVERY TEST")
    print("=" * 80)

    queries = {}

    for name, config in STREAMS.items():

        print()
        print(f"Starting {name} stream...")
        print(f"Topic      : {config['topic']}")
        print(f"Checkpoint : {config['checkpoint']}")
        print(f"Output     : {config['output']}")

        queries[name] = create_stream(
            spark,
            name,
            config,
        )

    print()
    print("=" * 80)
    print("Waiting for all available Kafka records to be processed...")
    print("=" * 80)

    for name, query in queries.items():

        query.awaitTermination()

        print(
            f"{name.capitalize()} stream completed."
        )

    print()
    print("=" * 80)
    print("P6.14 FIRST RUN COMPLETED")
    print("=" * 80)

    print()
    print("Records written to recovery-test output:")

    for name, config in STREAMS.items():

        df = spark.read.parquet(
            config["output"]
        )

        count = df.count()

        print(
            f"{name.capitalize():12} : {count} records"
        )

    print()
    print("=" * 80)
    print("CHECKPOINTS HAVE BEEN WRITTEN TO HDFS")
    print("=" * 80)

    spark.stop()


if __name__ == "__main__":
    main()