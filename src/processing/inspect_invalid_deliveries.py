from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("InspectInvalidDeliveries") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

invalid_orders = orders.filter(
    (col("order_status") == "delivered") &
    (col("order_delivered_customer_date").isNull())
)

print("Delivered orders with missing delivery dates:")
invalid_orders.show(20, truncate=False)

spark.stop()
