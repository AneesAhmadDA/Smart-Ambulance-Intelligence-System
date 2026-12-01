from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AmbulanceStreamingFoundation")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("============================================")
print("Spark Structured Streaming Foundation Test")
print("============================================")

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "ambulance-telemetry"

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

print("Kafka bootstrap servers:", KAFKA_BOOTSTRAP_SERVERS)
print("Kafka topic:", KAFKA_TOPIC)
print("Streaming DataFrame created successfully.")
print("Schema:")
df.printSchema()

query = (
    df.selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS kafka_value",
        "timestamp AS kafka_timestamp",
        "partition",
        "offset"
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 10)
    .option("checkpointLocation", "/tmp/spark-checkpoint-foundation")
    .start()
)

print("Streaming query started successfully.")
print("Waiting for Kafka records...")
print("Press Ctrl+C to stop the test.")

query.awaitTermination()
