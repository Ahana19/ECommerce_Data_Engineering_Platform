@'
# E-commerce Data Engineering & AI Analytics Platform

## System Architecture

This diagram shows the end-to-end data flow, from source data generation through the Medallion architecture, Spark processing, Delta Lake, analytics warehouse, and planned consumption layers.

## Architecture Diagram

```mermaid
flowchart TD
    A["E-commerce Source Data<br/>8 Datasets"] --> B["Python Data Ingestion"]
    B --> C["BRONZE LAYER<br/>Raw CSV Data"]
    C --> D["SILVER LAYER<br/>Cleaning and Validation"]
    D --> E["GOLD LAYER<br/>Facts and Dimensions"]
    E --> F["DuckDB Analytics Warehouse"]

    D --> G["PySpark Processing"]
    G --> H["Spark Silver Outputs"]
    H --> I["Spark Gold Transformations"]
    I --> J["Spark Gold Outputs"]

    J --> K["Delta Lake"]
    H --> K
    K --> L["Delta Lake Operations<br/>Time Travel, MERGE, UPDATE, DELETE, Schema Evolution"]
    K --> M["Lakehouse Validation"]

    F --> N["Power BI Dashboard<br/>(Planned)"]
    F --> O["AI Data Analyst<br/>(Planned)"]
    N --> P["Business Insights"]
    O --> P

    Q["Data Quality Framework"] -.-> D
    Q -.-> E
    Q -.-> M

    R["Python Pipeline Orchestration"] -.-> B
    R -.-> D
    R -.-> E

    S["Spark Pipeline Orchestration"] -.-> G
    T["Lakehouse Pipeline Orchestration"] -.-> K