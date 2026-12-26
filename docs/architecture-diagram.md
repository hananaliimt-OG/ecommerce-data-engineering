flowchart TB

    subgraph BATCH["BATCH PROCESSING"]
        A["Olist CSV Dataset"] --> B["Python Ingestion"]
        B --> C["Parquet Conversion"]
        C --> D["Azure Bronze"]
        D --> E["PySpark Transformation"]
        E --> F["Azure Silver"]
        F --> G["Daily Aggregation"]
        G --> H["Azure Gold"]
    end

    subgraph STREAM["REAL-TIME STREAMING"]
        I["Olist Order Records"] --> J["Python Kafka Producer"]
        J --> K["Apache Kafka<br/>ecommerce-orders"]
        K --> L["Spark Structured Streaming"]
        L --> M["Azure Bronze"]
        M --> N["PySpark Transformation"]
        N --> O["Azure Silver"]
        O --> P["Daily Aggregation"]
        P --> Q["Azure Gold"]
    end

    subgraph STORAGE["AZURE DATA LAKE STORAGE GEN2"]
        R["Bronze Layer"]
        S["Silver Layer"]
        T["Gold Layer"]
    end
