# Real-Time E-Commerce Data Engineering Project

## Project Overview

An end-to-end E-Commerce Data Engineering project built using Python, Apache Kafka, PySpark, and Microsoft Azure.

The project demonstrates both batch and real-time data processing by ingesting e-commerce order data, processing it through a Bronze-Silver-Gold architecture, and preparing it for analytics.

The project uses the Brazilian E-Commerce Public Dataset by Olist.

## Technologies Used

- Python
- Apache Kafka
- Apache Spark (PySpark)
- Microsoft Azure
- Azure Data Lake Storage Gen2
- Git and GitHub

## Project Architecture

### Architecture Diagram

See the complete architecture diagram here:

[View Project Architecture](docs/architecture-diagram.md)

### Batch Pipeline

Olist CSV → Python → Azure Bronze → PySpark → Silver → Gold

### Streaming Pipeline

Kafka Producer → Kafka → Spark Structured Streaming → Azure Bronze → Silver → Gold

### Batch Pipeline

Olist CSV Dataset  
→ Python  
→ Azure Data Lake Storage (Bronze)  
→ PySpark Transformations (Silver)  
→ Aggregations (Gold)

### Real-Time Streaming Pipeline

Olist Order Data  
→ Python Kafka Producer  
→ Apache Kafka  
→ Spark Structured Streaming  
→ Azure Data Lake Storage (Bronze)  
→ PySpark Transformations (Silver)  
→ Daily Order Aggregations (Gold)

## Azure Data Lake Structure

```text
ecommerce-data/
│
├── bronze/
│   ├── Olist batch datasets
│   └── streaming/
│       └── orders/
│
├── silver/
│   ├── orders/
│   └── streaming/
│       └── orders/
│
├── gold/
│   ├── daily_orders/
│   └── streaming/
│       └── daily_orders/
│
└── checkpoints/
    └── streaming/
        └── orders/
```

## Implemented Features

- Batch data ingestion and processing
- Kafka-based order streaming
- Spark Structured Streaming
- Azure Data Lake Storage Gen2 integration
- Bronze, Silver, and Gold data layers
- Data quality checks
- Daily order aggregations
- Azure output validation

## Streaming Pipeline Validation

The streaming pipeline was tested using 10 Olist order records and one test record.

Validation confirmed:
- 11 records in Streaming Silver
- 11 total orders in Streaming Gold
- Successful Parquet output in Azure Data Lake Storage

This is a pipeline functionality test, not a full-dataset streaming benchmark.

## Planned Technologies

- Snowflake
- dbt
- Apache Airflow
- Terraform

## Project Status

Batch and streaming pipelines implemented and validated.

Documentation and further enhancements are in progress.
