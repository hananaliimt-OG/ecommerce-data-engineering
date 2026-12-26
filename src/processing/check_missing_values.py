from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

spark = SparkSession.builder \
    .appName("MissingValuesCheck") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

print("Missing values by column:")

missing_values = orders.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in orders.columns
])

missing_values.show()

spark.stop()
