import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Load Azure credentials from .env
load_dotenv()

client_id = os.getenv("AZURE_CLIENT_ID")
client_secret = os.getenv("AZURE_CLIENT_SECRET")
tenant_id = os.getenv("AZURE_TENANT_ID")

if not all([client_id, client_secret, tenant_id]):
    raise ValueError("Azure credentials are missing from .env")

# Azure Storage configuration
storage_account = "hananecommercedata2026"
container = "ecommerce-data"

account_endpoint = f"{storage_account}.dfs.core.windows.net"

spark = SparkSession.builder \
    .appName("AzureDataLakeConnection") \
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.3.4"
    ) \
    .config(
        f"fs.azure.account.auth.type.{account_endpoint}",
        "OAuth"
    ) \
    .config(
        f"fs.azure.account.oauth.provider.type.{account_endpoint}",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
    ) \
    .config(
        f"fs.azure.account.oauth2.client.id.{account_endpoint}",
        client_id
    ) \
    .config(
        f"fs.azure.account.oauth2.client.secret.{account_endpoint}",
        client_secret
    ) \
    .config(
        f"fs.azure.account.oauth2.client.endpoint.{account_endpoint}",
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    ) \
    .getOrCreate()

# Test Azure Data Lake access
path = f"abfss://{container}@{account_endpoint}/bronze/"


try:
    hadoop_conf = spark._jsc.hadoopConfiguration()

    hadoop_conf.set(
        f"fs.azure.account.auth.type.{account_endpoint}",
        "OAuth"
    )

    hadoop_conf.set(
        f"fs.azure.account.oauth.provider.type.{account_endpoint}",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
    )

    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.id.{account_endpoint}",
        client_id
    )

    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.secret.{account_endpoint}",
        client_secret
    )

    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.endpoint.{account_endpoint}",
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    )

    Path = spark._jvm.org.apache.hadoop.fs.Path

    azure_path = Path(path)
    filesystem = azure_path.getFileSystem(hadoop_conf)

    print("\nAzure Data Lake connection successful!")
    print("\nFiles in Bronze folder:")

    for file in filesystem.listStatus(azure_path):
        print(file.getPath().getName())

except Exception as error:
    print("Azure connection failed:")
    print(error)

finally:
    spark.stop()

