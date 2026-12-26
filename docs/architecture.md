# E-Commerce Data Engineering Architecture

## 1. Overview

This project implements an end-to-end e-commerce data engineering pipeline using batch processing and real-time streaming.

The pipeline uses Apache Kafka for event streaming, Apache Spark for data processing, and Azure Data Lake Storage Gen2 for data storage.

The architecture follows the Medallion Architecture: Bronze, Silver, and Gold.

## 2. Technologies

- Python
- Apache Kafka
- Apache Spark (PySpark)
- Spark Structured Streaming
- Microsoft Azure
- Azure Data Lake Storage Gen2
- Git and GitHub

## 3. Batch Processing Architecture

The batch pipeline processes the Olist Brazilian E-Commerce dataset.

### Workflow

1. Raw CSV files are stored locally.
2. Python scripts ingest and inspect the datasets.
3. Data is converted into Parquet format.
4. Bronze data is stored in Azure Data Lake Storage.
5. PySpark transforms the Bronze data into Silver.
6. Gold data is created through daily order aggregations.

### Data Flow

Olist CSV Dataset  
→ Python Ingestion  
→ Parquet Conversion  
→ Azure Bronze  
→ PySpark Transformation  
→ Azure Silver  
→ Daily Aggregation  
→ Azure Gold

## 4. Streaming Architecture

The streaming pipeline demonstrates Kafka-based order ingestion.

### Workflow

1. Python Kafka Producer reads order records from the Olist orders dataset.
2. Records are published to the `ecommerce-orders` Kafka topic.
3. Spark Structured Streaming consumes messages from Kafka.
4. Parsed order records are written to Azure Bronze.
5. PySpark transforms the Bronze streaming data into Silver.
6. Daily order aggregations are written to Gold.

### Data Flow

Olist Order Records  
→ Python Kafka Producer  
→ Kafka Topic: ecommerce-orders  
→ Spark Structured Streaming  
→ Azure Bronze  
→ Azure Silver  
→ Azure Gold

## 5. Medallion Architecture

### Bronze Layer

Stores ingested raw data in Parquet format.

Paths:

- `bronze/`
- `bronze/streaming/orders`

### Silver Layer

Contains transformed and structured data.

Processing includes:

- Timestamp conversion
- Delivery date quality checks
- Data cleaning and transformation

Paths:

- `silver/orders`
- `silver/streaming/orders`

### Gold Layer

Contains aggregated data prepared for analytics.

The daily orders summary includes:

- `order_date`
- `total_orders`
- `delivered_orders`
- `cancelled_orders`

Paths:

- `gold/daily_orders`
- `gold/streaming/daily_orders`

## 6. Checkpointing

Spark Structured Streaming uses Azure Data Lake Storage to maintain checkpoint information.

Checkpoint path:

`checkpoints/streaming/orders`

This supports streaming query recovery and progress tracking.

## 7. Data Validation

The project includes validation scripts to verify:

- Data availability
- Schema correctness
- Record counts
- Missing delivery dates
- Duplicate records
- Gold aggregation results

## 8. Cloud Storage

Azure Data Lake Storage Gen2 is used as the central storage layer.

Authentication is configured using Azure service principal credentials loaded through environment variables.

Sensitive credentials are stored in `.env` and excluded from Git tracking.

## 9. Current Implementation Scope

The batch and streaming pipelines have been implemented and tested.

The streaming pipeline was functionally validated using a small test batch of 10 Olist orders and one test record.

Snowflake, db
