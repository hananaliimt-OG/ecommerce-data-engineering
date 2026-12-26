from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("DuplicateCheck") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

total_records = orders.count()

unique_orders = orders.select("order_id").distinct().count()

duplicate_count = total_records - unique_orders

print("Total records:", total_records)
print("Unique orders:", unique_orders)
print("Duplicate orders:", duplicate_count)

spark.stop()
