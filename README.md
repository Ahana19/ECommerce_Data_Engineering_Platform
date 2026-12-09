
# E-commerce Data Engineering & AI Analytics Platform

An end-to-end data engineering and analytics platform that simulates an e-commerce business and transforms raw transactional data into analytics-ready datasets using Python, PySpark, Delta Lake, and DuckDB.

The project implements a Medallion Architecture (Bronze, Silver, Gold), data quality validation, incremental ingestion, distributed data processing, and a Lakehouse storage layer. It is designed to support interactive business intelligence and AI-powered analytics.

---

## Project Objectives

- Build an end-to-end data engineering pipeline.
- Implement Bronze, Silver, and Gold data layers.
- Perform batch and incremental data ingestion.
- Implement data cleaning and validation.
- Process datasets using PySpark.
- Store processed datasets in Parquet and Delta Lake formats.
- Build a DuckDB analytical warehouse.
- Prepare business-ready datasets for Power BI.
- Develop an AI-powered natural language analytics application.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python |
| Data Processing | Pandas, PySpark |
| Distributed Processing | Apache Spark |
| Lakehouse | Delta Lake |
| Storage Formats | CSV, Parquet, Delta |
| Data Warehouse | DuckDB |
| Query Language | SQL |
| Data Validation | Python, JSON-based Data Contracts |
| Visualization | Power BI Desktop (planned) |
| AI Application | Python, LLM, SQL (planned) |
| Version Control | Git, GitHub |
| Development Environment | VS Code |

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
              +-----------+-----------+
              |                       |
              v                       v
       DUCKDB WAREHOUSE         DELTA LAKE
              |                       |
              +-----------+-----------+
                          |
                          v
                  ANALYTICS LAYER
                          |
              +-----------+-----------+
              |                       |
              v                       v
           POWER BI              AI ANALYST
           (Planned)              (Planned)
```

---

## Medallion Architecture

### 1. Bronze Layer

Stores raw ingested e-commerce datasets.

### 2. Silver Layer

Contains cleaned and transformed datasets with standardized formats and validated business rules.

### 3. Gold Layer

Contains analytics-ready fact and dimension tables organized using a star schema.

### 4. Delta Lake

Stores Delta versions of all eight Silver and five Gold datasets.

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

Total source records: **61,738**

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
- Comparison against existing Pandas Gold outputs.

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

---

## Key Business Metrics

Existing Gold and DuckDB analytics:

| Metric | Value |
|---|---:|
| Total Orders | 5,000 |
| Total Revenue | ₹12,579,544.51 |
| Average Order Value | ₹2,515.91 |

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
|   |-- validate_all_silver.py
|
|-- spark/
|   |-- read_products.py
|   |-- transform_products.py
|   |-- product_sales_analysis.py
|   |-- product_sales_ranking.py
|   |-- partitioning_demo.py
|   |-- write_partitioned_products.py
|   |-- run_spark_pipeline.py
|   |-- run_lakehouse_pipeline.py
|   |-- silver_to_delta.py
|   |-- gold_to_delta.py
|   |-- validate_delta_lake.py
|   |-- delta_products_demo.py
|   |-- delta_table_history.py
|   |-- delta_time_travel_demo.py
|   |-- delta_update_delete_demo.py
|   |-- delta_merge_demo.py
|   |-- delta_schema_demo.py
|   |-- delta_vacuum_demo.py
|
|-- sql/
|   |-- analytics_queries.sql
|   |-- create_database.py
|   |-- run_query.py
|
|-- config/
|   |-- ingestion_config.json
|   |-- pipeline_config.json
|   |-- spark_pipeline_config.json
|
|-- docs/
|   |-- gold_data_dictionary.md
|
|-- logs/
|
|-- tests/
|-- README.md
|-- .gitignore
```

---

## Running the Project

### 1. Clone the Repository

```bash
git clone <https://github.com/Ahana19/ECommerce_Data_Engineering_Platform.git>
cd ECommerce_Data_Engineering_Platform
```

### 2. Create a Virtual Environment

```bash
python -m venv .venv
```

Activate it on Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

Install the required Python packages:

```powershell
pip install pandas pyspark delta-spark duckdb
```

### 4. Run the Python Pipeline

```powershell
python src/run_pipeline.py
```

### 5. Run the Spark Pipeline

```powershell
python spark/run_spark_pipeline.py
```

### 6. Run the Lakehouse Pipeline

```powershell
python spark/run_lakehouse_pipeline.py
```

**Note:** The Spark and Delta Lake components require compatible Java, Hadoop/Windows native binaries, and environment configuration. Refer to the project setup documentation before running them on another machine.

---

## Current Project Status

| Component | Status |
|---|---|
| Data Generation | Completed |
| Bronze Ingestion | Completed |
| Silver Transformations | Completed |
| Gold Star Schema | Completed |
| Data Quality Framework | Completed |
| Incremental Ingestion | Completed |
| Python Pipeline Orchestration | Completed |
| DuckDB Warehouse | Completed |
| PySpark Transformations | Completed |
| Spark Pipeline Orchestration | Completed |
| Delta Lake Operations | Completed |
| Unified Lakehouse Pipeline | Completed |
| Power BI Dashboard | Planned |
| AI Data Analyst | Planned |
| Deployment | Planned |

---

## Future Enhancements

- Interactive Power BI dashboards.
- Natural language to SQL analytics.
- AI-powered business insights.
- Interactive charts and KPI visualizations.
- GitHub portfolio documentation.
- Free deployment of the analytics application.

---

## Author

Developed as an end-to-end data engineering and analytics portfolio project.

**Core Focus:** Python | SQL | PySpark | Delta Lake | DuckDB | Data Engineering | Business Intelligence | AI Analytics
