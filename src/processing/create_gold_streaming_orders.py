import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    count,
    sum as spark_sum,
    when
)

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
    .appName("CreateGoldStreamingOrders")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.3.4"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

hadoop_conf = spark._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.auth.type.{account_endpoint}", "OAuth"
)
hadoop_conf.set(
    f"fs.azure.account.oauth.provider.type.{account_endpoint}",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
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
    f"abfss://ecommerce-data@{account_endpoint}/"
    "silver/streaming/orders"
)

gold_path = (
    f"abfss://ecommerce-data@{account_endpoint}/"
    "gold/streaming/daily_orders"
)

orders = spark.read.parquet(silver_path)

orders = orders.withColumn(
    "order_date",
    to_date(col("order_purchase_timestamp"))
)

daily_summary = orders.groupBy("order_date").agg(
    count("order_id").alias("total_orders"),
    spark_sum(
        when(col("order_status") == "delivered", 1).otherwise(0)
    ).alias("delivered_orders"),
    spark_sum(
        when(col("order_status") == "canceled", 1).otherwise(0)
    ).alias("cancelled_orders")
)

daily_summary.write.mode("overwrite").parquet(gold_path)

print("Gold streaming orders summary created!")
print("Total days:", daily_summary.count())

daily_summary.orderBy("order_date").show(10, truncate=False)

print("Gold output:", gold_path)

spark.stop()
