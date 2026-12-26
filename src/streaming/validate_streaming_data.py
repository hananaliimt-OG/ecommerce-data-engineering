from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("ValidateStreamingData") \
    .getOrCreate()

df = spark.read.parquet("data/streaming/orders")

print("Total streaming records:", df.count())

df.select(
    "order_id",
    "customer_id",
    "order_status"
).show(truncate=False)

spark.stop()
