import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when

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
    .appName("CreateSilverOrders")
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

bronze_path = (
    f"abfss://ecommerce-data@{account_endpoint}/"
    "bronze/olist_orders_dataset.parquet"
)

silver_path = (
    f"abfss://ecommerce-data@{account_endpoint}/"
    "silver/orders"
)

orders = spark.read.parquet(bronze_path)

# Convert date columns from strings to timestamps
date_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for column in date_columns:
    orders = orders.withColumn(
        column,
        to_timestamp(col(column))
    )

# Add a flag to identify delivered orders missing actual delivery dates
orders = orders.withColumn(
    "delivery_date_quality",
    when(
        (col("order_status") == "delivered")
        & col("order_delivered_customer_date").isNull(),
        "missing_delivery_date"
    ).otherwise("valid_or_not_applicable")
)

# Save the cleaned dataset as Parquet in Silver
orders.write.mode("overwrite").parquet(silver_path)

print("Silver orders dataset created successfully!")
print("Total records:", orders.count())
print("Silver output:", silver_path)

spark.stop()
