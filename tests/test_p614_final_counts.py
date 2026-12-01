from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("P614-Final-Counts")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


paths = {
    "telemetry": "hdfs://namenode:8020/data/p614_recovery_test/ambulance_telemetry",
    "emergency": "hdfs://namenode:8020/data/p614_recovery_test/emergency_events",
    "dispatch": "hdfs://namenode:8020/data/p614_recovery_test/dispatch_events",
    "hospital": "hdfs://namenode:8020/data/p614_recovery_test/hospital_capacity",
}


print()
print("=" * 60)
print("P6.14 FINAL RECOVERY COUNTS")
print("=" * 60)


for name, path in paths.items():

    df = spark.read.parquet(path)

    count = df.count()

    print(f"{name.capitalize():12} : {count} records")


print("=" * 60)


spark.stop()