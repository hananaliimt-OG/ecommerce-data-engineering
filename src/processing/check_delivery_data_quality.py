from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("DeliveryDataQuality") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

invalid_orders = orders.filter(
    (col("order_status") == "delivered") &
    (col("order_delivered_customer_date").isNull())
)

total_invalid = invalid_orders.count()

print("DATA QUALITY REPORT")
print("-------------------")
print("Delivered orders with missing delivery dates:", total_invalid)

spark.stop()
