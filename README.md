# E-commerce Data Engineering & AI Analytics Platform

An end-to-end data engineering and analytics platform that simulates an e-commerce business and transforms raw transactional data into analytics-ready datasets using Python, PySpark, Delta Lake, DuckDB, and Databricks.

The project implements a Medallion Architecture (Bronze, Silver, Gold), metadata-driven ingestion, data quality validation, distributed processing, Lakehouse storage, and SQL-based business analytics. It includes both a local data engineering pipeline and a cloud-based implementation using Databricks Free Edition.

---

## Project Objectives

- Build an end-to-end data engineering pipeline.
- Implement Bronze, Silver, and Gold data layers.
- Perform batch and incremental data ingestion.
- Implement data cleaning and data quality validation.
- Process datasets using PySpark.
- Store processed datasets in Parquet and Delta Lake formats.
- Build a DuckDB analytical warehouse.
- Implement a Lakehouse architecture using Databricks.
- Perform business analytics using SQL.
- Prepare analytics-ready datasets for future BI and AI applications.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python |
| Data Processing | Pandas, PySpark |
| Distributed Processing | Apache Spark |
| Lakehouse | Delta Lake |
| Cloud Data Platform | Databricks Free Edition |
| Data Governance | Unity Catalog |
| Storage Formats | CSV, Parquet, Delta |
| Data Warehouse | DuckDB |
| Query Language | SQL |
| Data Validation | Python, JSON-based Data Contracts |
| Version Control | Git, GitHub |
| Development Environment | VS Code, Databricks Workspace |

---

## Architecture

```text
                  E-COMMERCE SOURCE DATA
                           |
                           v
                  PYTHON DATA INGESTION
                           |
                           v
                  +------------------+
                  |   BRONZE LAYER   |
                  |   Raw CSV Data   |
                  +------------------+
                           |
                           v
                  +------------------+
                  |   SILVER LAYER   |
                  | Cleaning &       |
                  | Transformation   |
                  +------------------+
                           |
                           v
                  +------------------+
                  |    GOLD LAYER    |
                  | Facts &          |
                  | Dimensions       |
                  +------------------+
                           |
              +------------+------------+
              |                         |
              v                         v
       DUCKDB WAREHOUSE            DELTA LAKE
              |                         |
              |                         v
              |                 DATABRICKS
              |                 FREE EDITION
              |                         |
              |                 UNITY CATALOG
              |                         |
              |                 13 MANAGED DELTA
              |                      TABLES
              |                         |
              +------------+------------+
                           |
                           v
                    SQL ANALYTICS
                    14 BUSINESS QUERIES
```

---

## Medallion Architecture

### 1. Bronze Layer

Stores raw ingested e-commerce datasets.

- Eight source datasets in CSV format.
- Metadata-driven ingestion configuration.
- Append and upsert ingestion strategies.
- Row-hash-based change detection.
- Incremental data snapshots and ingestion metadata.

### 2. Silver Layer

Contains cleaned and transformed datasets with standardized formats and validated business rules.

- Data cleaning and standardization.
- Duplicate and null handling.
- Type conversions.
- Referential integrity checks.
- Pandas and PySpark implementations.

### 3. Gold Layer

Contains analytics-ready fact and dimension tables organized using a star schema.

- Fact orders.
- Fact order items.
- Customer dimension.
- Product dimension.
- Date dimension.

### 4. Delta Lake

Stores Delta versions of all eight Silver and five Gold datasets.

Implemented features:

- ACID transactions.
- Transaction history.
- Time travel.
- UPDATE and DELETE operations.
- MERGE operations.
- Schema enforcement and evolution.
- VACUUM demonstration.

---

## Source Datasets

The platform contains eight simulated e-commerce datasets.

| Dataset | Records |
|---|---:|
| Customers | 1,000 |
| Products | 200 |
| Orders | 5,000 |
| Order Items | 14,938 |
| Payments | 5,000 |
| Shipments | 5,000 |
| Returns | 600 |
| Events | 30,000 |
| **Total** | **61,738** |

---

## Gold Data Model

The Gold layer contains five analytics-ready tables.

| Table | Records | Type |
|---|---:|---|
| fact_orders | 5,000 | Fact |
| fact_order_items | 14,938 | Fact |
| dim_customers | 1,000 | Dimension |
| dim_products | 200 | Dimension |
| dim_date | 731 | Dimension |

---

## Databricks Implementation

The local Lakehouse implementation was extended to Databricks Free Edition.

### Databricks Environment

- Databricks Free Edition workspace.
- Serverless compute.
- Apache Spark.
- Unity Catalog.
- Managed Delta tables.
- Databricks SQL.

### Bronze Data Upload

Uploaded all eight local Bronze CSV datasets to a Unity Catalog volume:

`workspace.ecommerce.bronze_volume`

### Silver Layer

Created eight managed Delta tables in the `workspace.ecommerce` schema.

| Table | Records |
|---|---:|
| silver_customers | 1,000 |
| silver_products | 200 |
| silver_orders | 5,000 |
| silver_order_items | 14,938 |
| silver_payments | 5,000 |
| silver_shipments | 5,000 |
| silver_returns | 600 |
| silver_events | 30,000 |

### Gold Layer

Created five managed Delta tables in the same schema.

| Table | Records |
|---|---:|
| fact_orders | 5,000 |
| fact_order_items | 14,938 |
| dim_customers | 1,000 |
| dim_products | 200 |
| dim_date | 731 |

### Data Validation

Validated all 13 managed Delta tables against their expected record counts.

| Validation Metric | Result |
|---|---:|
| Expected tables | 13 |
| Passed | 13 |
| Failed | 0 |
| Silver records | 61,738 |
| Gold records | 21,869 |

**Validation Result: 13/13 tables passed.**

### Databricks SQL Analytics

Created a dedicated SQL analytics notebook named `ECommerce_SQL_Analytics` containing 14 business analysis queries.

The analyses cover:

1. Monthly revenue and order trends.
2. Product category sales.
3. Top 10 products by revenue.
4. Customer performance by state.
5. Order status analysis.
6. Weekday versus weekend sales.
7. Top 10 customers by lifetime value.
8. Month-over-month revenue growth.
9. Year-over-year revenue growth.
10. Payment method analysis.
11. Return analysis by category.
12. Shipment status analysis.
13. Delivery time by carrier.
14. Customer repeat-purchase segmentation.

---

## Key Engineering Features

### Data Ingestion

- Metadata-driven ingestion configuration.
- Append and upsert ingestion strategies.
- Row-hash-based change detection.
- Incremental data snapshots.
- Ingestion metadata tracking.

### Data Quality

- JSON-driven data contracts.
- Null and duplicate checks.
- Referential integrity validation.
- Silver and Gold validation.
- Data quality reports.

### Pipeline Orchestration

- Config-driven Python pipeline.
- Logging and error handling.
- Failure detection and recovery.
- Automated pipeline execution.

### PySpark

- DataFrame transformations.
- Filtering and joins.
- Aggregations and window functions.
- Partitioning and Parquet storage.
- Spark Silver and Gold transformations.
- Comparison against existing Pandas outputs.

### Delta Lake

- Delta table creation.
- Transaction history.
- Time travel.
- UPDATE and DELETE.
- MERGE operations.
- Schema enforcement and evolution.
- VACUUM demonstration.
- Unified Lakehouse pipeline.
- Validation of 13 Delta tables.

### SQL and DuckDB

- Local analytical warehouse.
- Star schema.
- Business intelligence queries.
- Revenue and product analytics.

### Databricks

- Bronze data upload to Unity Catalog Volume.
- PySpark-based Silver transformations.
- Gold fact and dimension table creation.
- Managed Delta table storage.
- Cross-table record-count validation.
- SQL-based business analytics.

---

## Key Business Metrics

Based on the local Gold and DuckDB order analytics:

| Metric | Value |
|---|---:|
| Total Orders | 5,000 |
| Total Revenue | ₹12,579,544.51 |
| Average Order Value | ₹2,515.91 |

Additional business insights include customer segmentation, category-wise revenue, payment distribution, shipment performance, and revenue growth analysis.

---

## Project Structure

```text
ECommerce/
|
|-- data/
|   |-- bronze/
|   |-- silver/
|   |-- gold/
|   |-- incremental/
|   |-- quality_reports/
|   |-- warehouse/
|   |-- spark/
|   |-- delta/
|   |-- ingestion_metadata/
|
|-- src/
|   |-- bronze_ingestion.py
|   |-- run_pipeline.py
|
|-- transformation/
|   |-- silver/
|   |-- gold/
|
|-- validation/
|   |-- rules/
|   |-- data_validator.py
|   |-- run_validation.py
|   |-- validate_gold.py
|   |