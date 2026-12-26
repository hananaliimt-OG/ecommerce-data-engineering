from dotenv import load_dotenv
import os

from pyspark.sql import SparkSession

load_dotenv()

client_id = os.getenv("AZURE_CLIENT_ID")
client_secret = os.getenv("AZURE_CLIENT_SECRET")
tenant_id = os.getenv("AZURE_TENANT_ID")

storage_account = "hananecommercedata2026"
account_endpoint = f"{storage_account}.dfs.core.windows.net"

spark = SparkSession.builder \
    .appName("ReadBronzeOrders") \
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.3.4"
    ) \
    .getOrCreate()

hadoop_conf = spark._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.auth.type.{account_endpoint}", "OAuth"
)
hadoop_conf.set(
    f"fs.azure.account.oauth.provider.type.{account_endpoint}",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
)
hadoop_conf.set(
    f"fs.azure.account.oauth2.client.id.{account_endpoint}", client_id
)
hadoop_conf.set(
    f"fs.azure.account.oauth2.client.secret.{account_endpoint}",
    client_secret
)
hadoop_conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{account_endpoint}",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
)

path = (
    f"abfss://ecommerce-data@{account_endpoint}/"
    "bronze/olist_orders_dataset.parquet"
)

orders = spark.read.parquet(path)

print("Total orders:", orders.count())

print("Schema:")
orders.printSchema()

print("First 5 records:")
orders.show(5, truncate=False)

spark.stop()
