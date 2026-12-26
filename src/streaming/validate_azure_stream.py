from pyspark.sql import SparkSession
from dotenv import load_dotenv
import os

load_dotenv()

client_id = os.getenv("AZURE_CLIENT_ID")
client_secret = os.getenv("AZURE_CLIENT_SECRET")
tenant_id = os.getenv("AZURE_TENANT_ID")

storage_account = "hananecommercedata2026"

spark = SparkSession.builder \
    .appName("ValidateAzureStreaming") \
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

path = "abfss://ecommerce-data@hananecommercedata2026.dfs.core.windows.net/bronze/streaming/orders"

df = spark.read.parquet(path)

print("Total records in Azure:", df.count())

df.select(
    "order_id",
    "customer_id",
    "order_status"
).show(10, truncate=False)

spark.stop()
