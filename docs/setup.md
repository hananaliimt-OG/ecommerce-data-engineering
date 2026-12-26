# Project Setup Guide

This document explains how to set up and run the E-Commerce Data Engineering project.

## Prerequisites

The following tools are required:

- Python 3.13.5
- Apache Spark 3.5.7
- Apache Kafka
- Java
- Azure CLI
- Git

## 1. Clone the Repository

```bash
git clone https://github.com/hananaliimt-OG/ecommerce-data-engineering.git

cd ecommerce-data-engineering

## 2. Create Python Virtual Environment

```bash
python3 -m venv .venv

source .venv/bin/activate

## 3. Install Dependencies

```bash
pip install -r requirements.txt

## 4. Azure Configuration

The project uses Azure Data Lake Storage Gen2 (ADLS Gen2).

Configure the following environment variables:

- AZURE_CLIENT_ID
- AZURE_CLIENT_SECRET
- AZURE_TENANT_ID

Store credentials in a `.env` file.

Never commit `.env` or expose Azure credentials publicly.

## 5. Batch Pipeline

Run the batch ingestion scripts:

```bash
python src/ingestion/ingest_data.py

python src/ingestion/convert_to_parquet.py

Run the Silver layer transformation:

```bash
spark-submit \
--packages org.apache.hadoop:hadoop-azure:3.3.4 \
src/processing/create_silver_orders.py

Run the Gold layer aggregation:

```bash
spark-submit \
--packages org.apache.hadoop:hadoop-azure:3.3.4 \
src/processing/create_gold_daily_orders.py

## 6. Streaming Pipeline

Start the Kafka broker first.

Run the Spark Structured Streaming application:

```bash
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.apache.hadoop:hadoop-azure:3.3.4 \
src/streaming/spark_kafka_stream.py

Run the Kafka producer in another terminal:

```bash
python src/streaming/order_producer.py

## 7. Data Storage

The project uses Azure Data Lake Storage Gen2 with a Medallion Architecture:

- Bronze: Raw ingested data
- Silver: Cleaned and transformed data
- Gold: Aggregated analytical data

## 8. Important Notes

- Raw dataset files are not included in the GitHub repository.
- Azure credentials must be configured separately.
- Azure resource usage may incur charges after available credits are exhausted.
- Snowflake, dbt, Airflow, and Terraform are planned technologies, not currently implemented.
