from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

spark = SparkSession.builder \
    .appName("MissingValuesByStatus") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

result = orders.groupBy("order_status").agg(
    sum(col("order_delivered_customer_date").isNull().cast("int"))
    .alias("missing_delivery_dates")
)

result.show()

spark.stop()
