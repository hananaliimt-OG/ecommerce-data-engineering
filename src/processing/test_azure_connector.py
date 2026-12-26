from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AzureConnectorTest") \
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.3.4"
    ) \
    .getOrCreate()

print("Spark version:", spark.version)

print("Azure connector test completed!")

spark.stop()
