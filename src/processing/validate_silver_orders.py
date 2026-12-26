import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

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
    .appName("ValidateSilverOrders")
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

silver_path = (
    f"abfss://ecommerce-data@{account_endpoint}/silver/orders"
)

orders = spark.read.parquet(silver_path)

print("\n1. TOTAL RECORDS")
print("Total orders:", orders.count())

print("\n2. DATA SCHEMA")
orders.printSchema()

print("\n3. MISSING VALUES")
orders.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in orders.columns
]).show(truncate=False)

print("\n4. DELIVERY DATA QUALITY")
orders.groupBy("delivery_date_quality").count().show()

print("\n5. DELIVERED ORDERS WITH MISSING DELIVERY DATES")
orders.filter(
    (col("order_status") == "delivered")
    & col("order_delivered_customer_date").isNull()
).count()

print("Validation completed!")

spark.stop()
