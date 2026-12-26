import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

client_id = os.getenv("AZURE_CLIENT_ID")
client_secret = os.getenv("AZURE_CLIENT_SECRET")
tenant_id = os.getenv("AZURE_TENANT_ID")

if not all([client_id, client_secret, tenant_id]):
    raise ValueError("Azure credentials are missing from .env")

storage_account = "hananecommercedata2026"
account_endpoint = f"{storage_account}.dfs.core.windows.net"

spark = (
    SparkSession.builder
    .appName("ValidateGoldStreamingOrders")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.3.4"
    )
    .getOrCreate()
)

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

gold_path = (
    f"abfss://ecommerce-data@{account_endpoint}/gold/streaming/daily_orders"
)

daily_orders = spark.read.parquet(gold_path)

print("\n1. TOTAL DAYS")
print("Total days:", daily_orders.count())

print("\n2. DATA SCHEMA")
daily_orders.printSchema()

print("\n3. SAMPLE RECORDS")
daily_orders.orderBy("order_date").show(10, truncate=False)

print("\n4. CHECK TOTAL ORDERS")
print("Total orders across all days:", daily_orders.agg(
    {"total_orders": "sum"}
).collect()[0][0])

print("\nValidation completed!")

spark.stop()
