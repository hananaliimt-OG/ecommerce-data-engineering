from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("EcommerceDataEngineering") \
    .master("local[*]") \
    .getOrCreate()

# Read orders dataset
orders = spark.read.parquet(
    "data/processed/olist_orders_dataset.parquet"
)

# Display dataset information
print("Total records:", orders.count())

print("Dataset schema:")
orders.printSchema()

print("First 5 records:")
orders.show(5)

# Stop Spark session
spark.stop()
