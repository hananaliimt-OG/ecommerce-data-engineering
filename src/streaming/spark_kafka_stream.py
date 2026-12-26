from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType
from dotenv import load_dotenv
import os

load_dotenv()

client_id = os.getenv("AZURE_CLIENT_ID")
client_secret = os.getenv("AZURE_CLIENT_SECRET")
tenant_id = os.getenv("AZURE_TENANT_ID")

storage_account = "hananecommercedata2026"

spark = SparkSession.builder \
    .appName("EcommerceKafkaStreaming") \
    .config(
        f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
        "OAuth"
    ) \
    .config(
        f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
    ) \
    .config(
        f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
        client_id
    ) \
    .config(
        f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
        client_secret
    ) \
    .config(
        f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True)
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ecommerce-orders") \
    .option("startingOffsets", "latest") \
    .load()

orders_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        order_schema
    ).alias("order")
).select("order.*")

query = orders_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "abfss://ecommerce-data@hananecommercedata2026.dfs.core.windows.net/bronze/streaming/orders") \
    .option("checkpointLocation", "abfss://ecommerce-data@hananecommercedata2026.dfs.core.windows.net/checkpoints/streaming/orders") \
    .start()

query.awaitTermination()
