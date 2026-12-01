from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("HDFSConnectivityTest") \
    .master("local[2]") \
    .getOrCreate()

print("=== Spark HDFS Connectivity Test ===")

path = spark._jvm.org.apache.hadoop.fs.Path("hdfs://namenode:8020/data")
fs = path.getFileSystem(
    spark.sparkContext._jsc.hadoopConfiguration()
)

print("HDFS URI:", path.toString())
print("Exists:", fs.exists(path))

if fs.exists(path):
    print("=== HDFS /data contents ===")
    for item in fs.listStatus(path):
        print(item.getPath().toString())

spark.stop()

print("=== HDFS TEST COMPLETE ===")