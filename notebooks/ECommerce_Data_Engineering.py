# Databricks notebook source
# ==========================================
# DATABRICKS ENVIRONMENT VERIFICATION
# ==========================================

print("======================================")
print("ECOMMERCE DATA ENGINEERING PLATFORM")
print("DATABRICKS ENVIRONMENT CHECK")
print("======================================")

# Check Python
import sys

print("\nSTEP 1: PYTHON")
print("Python Version:", sys.version)

# Check Spark
print("\nSTEP 2: APACHE SPARK")
print("Spark Version:", spark.version)

# Create a sample Spark DataFrame
print("\nSTEP 3: SPARK DATAFRAME")

df = spark.range(1, 6)

df.show()

# Check number of records
print("STEP 4: RECORD COUNT")
print("Total Records:", df.count())

print("\nDATABRICKS ENVIRONMENT VERIFIED!")

# COMMAND ----------

# Create a dedicated schema for the e-commerce project

spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.ecommerce
COMMENT 'E-commerce Data Engineering and Analytics Project'
""")

# Display available schemas
spark.sql("SHOW SCHEMAS IN workspace").show(truncate=False)

# COMMAND ----------

# Create a managed Unity Catalog volume

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.ecommerce.bronze_volume
COMMENT 'Raw e-commerce source datasets - Bronze layer'
""")

# Verify volume creation
spark.sql("""
SHOW VOLUMES IN workspace.ecommerce
""").show(truncate=False)

# COMMAND ----------


# ==========================================
# DATABRICKS BRONZE LAYER VALIDATION
# ==========================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/"

datasets = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
    "events"
]

expected_counts = {
    "customers": 1000,
    "products": 200,
    "orders": 5000,
    "order_items": 14938,
    "payments": 5000,
    "shipments": 5000,
    "returns": 600,
    "events": 30000
}

print("=" * 65)
print("DATABRICKS BRONZE LAYER VALIDATION")
print("=" * 65)

results = []

for dataset in datasets:

    file_path = f"{BRONZE_PATH}{dataset}.csv"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(file_path)
    )

    actual_count = df.count()
    expected_count = expected_counts[dataset]

    status = "PASS" if actual_count == expected_count else "CHECK"

    results.append(
        (dataset, expected_count, actual_count, status)
    )

    print(
        f"{dataset:15} | Expected: {expected_count:6} "
        f"| Actual: {actual_count:6} | {status}"
    )

print("=" * 65)

results_df = spark.createDataFrame(
    results,
    ["dataset", "expected_records", "actual_records", "status"]
)

results_df.show(truncate=False)

print("TOTAL BRONZE RECORDS:", sum(r[2] for r in results))


# COMMAND ----------

# ==========================================
# BRONZE SCHEMA INSPECTION
# ==========================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/"

datasets = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
    "events"
]

for dataset in datasets:

    print("\n" + "=" * 70)
    print(f"DATASET: {dataset.upper()}")
    print("=" * 70)

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{BRONZE_PATH}{dataset}.csv")
    )

    print("COLUMNS:", df.columns)

    df.printSchema()

    print("SAMPLE RECORDS:")
    df.show(3, truncate=False)

# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - CUSTOMERS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/customers.csv"

SILVER_TABLE = "workspace.ecommerce.silver_customers"

print("=" * 65)
print("SILVER CUSTOMERS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Original rows:", initial_rows)

# STEP 2: Clean customer_id
df = df.withColumn(
    "customer_id",
    F.trim(F.col("customer_id").cast("string"))
)

# STEP 3: Remove duplicate customer IDs
df = df.dropDuplicates(["customer_id"])

# STEP 4: Clean text columns
for column in ["first_name", "last_name", "city", "state"]:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Standardize email
df = df.withColumn(
    "email",
    F.lower(F.trim(F.col("email").cast("string")))
)

# STEP 6: Convert signup_date
df = df.withColumn(
    "signup_date",
    F.to_date(F.col("signup_date"))
)

# STEP 7: Remove records with missing required fields
df = df.dropna(
    subset=["customer_id", "email", "signup_date"]
)

# STEP 8: Calculate cleaned records
cleaned_rows = df.count()

print("Cleaned rows:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 9: Save as a managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 10: Verify the table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.show(5, truncate=False)

print("\nSILVER CUSTOMERS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - PRODUCTS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/products.csv"

SILVER_TABLE = "workspace.ecommerce.silver_products"

print("=" * 65)
print("SILVER PRODUCTS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate product IDs
df = df.dropDuplicates(["product_id"])

# STEP 4: Clean text columns
text_columns = [
    "product_name",
    "category",
    "brand"
]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Convert numeric columns
df = (
    df
    .withColumn(
        "price",
        F.col("price").cast("double")
    )
    .withColumn(
        "stock_quantity",
        F.col("stock_quantity").cast("double")
    )
)

# STEP 6: Remove records with missing critical fields
df = df.dropna(
    subset=[
        "product_id",
        "product_name",
        "category",
        "price"
    ]
)

# STEP 7: Remove negative prices
df = df.filter(F.col("price") >= 0)

# STEP 8: Replace missing stock with zero
# Negative stock is clipped to zero
df = df.withColumn(
    "stock_quantity",
    F.greatest(
        F.coalesce(F.col("stock_quantity"), F.lit(0.0)),
        F.lit(0.0)
    ).cast("integer")
)

# STEP 9: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 10: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 11: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER PRODUCTS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - ORDERS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/orders.csv"

SILVER_TABLE = "workspace.ecommerce.silver_orders"

print("=" * 65)
print("SILVER ORDERS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate order IDs
df = df.dropDuplicates(["order_id"])

# STEP 4: Clean text fields
text_columns = [
    "order_status",
    "payment_method"
]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Standardize status and payment method
df = (
    df
    .withColumn(
        "order_status",
        F.initcap(F.col("order_status"))
    )
    .withColumn(
        "payment_method",
        F.initcap(F.col("payment_method"))
    )
)

# STEP 6: Convert data types
df = (
    df
    .withColumn(
        "order_date",
        F.to_timestamp(
            F.col("order_date"),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "total_amount",
        F.col("total_amount").cast("double")
    )
)

# STEP 7: Remove records with invalid critical fields
df = df.dropna(
    subset=[
        "order_id",
        "customer_id",
        "order_date",
        "total_amount"
    ]
)

# STEP 8: Remove negative order amounts
df = df.filter(
    F.col("total_amount") >= 0
)

# STEP 9: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 10: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 11: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER ORDERS TRANSFORMATION COMPLETED!")



# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - ORDER ITEMS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/order_items.csv"

SILVER_TABLE = "workspace.ecommerce.silver_order_items"

print("=" * 65)
print("SILVER ORDER ITEMS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate order item IDs
df = df.dropDuplicates(["order_item_id"])

# STEP 4: Convert numeric fields
numeric_columns = [
    "quantity",
    "unit_price",
    "total_price"
]

for column in numeric_columns:
    df = df.withColumn(
        column,
        F.col(column).cast("double")
    )

# STEP 5: Remove rows missing required values
df = df.dropna(
    subset=[
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_price"
    ]
)

# STEP 6: Keep only valid quantities and non-negative prices
df = df.filter(
    (F.col("quantity") > 0) &
    (F.col("unit_price") >= 0) &
    (F.col("total_price") >= 0)
)

# STEP 7: Standardize quantity as integer
df = df.withColumn(
    "quantity",
    F.col("quantity").cast("integer")
)

# STEP 8: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 9: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 10: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER ORDER ITEMS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - PAYMENTS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/payments.csv"

SILVER_TABLE = "workspace.ecommerce.silver_payments"

print("=" * 65)
print("SILVER PAYMENTS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate payment IDs
df = df.dropDuplicates(["payment_id"])

# STEP 4: Clean text fields
text_columns = [
    "payment_method",
    "payment_status",
    "transaction_id"
]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Standardize payment method and status
df = (
    df
    .withColumn(
        "payment_method",
        F.initcap(F.col("payment_method"))
    )
    .withColumn(
        "payment_status",
        F.initcap(F.col("payment_status"))
    )
)

# STEP 6: Convert date and amount
df = (
    df
    .withColumn(
        "payment_date",
        F.to_timestamp(
            F.col("payment_date"),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "amount",
        F.col("amount").cast("double")
    )
)

# STEP 7: Remove records missing essential fields
df = df.dropna(
    subset=[
        "payment_id",
        "order_id",
        "payment_date",
        "payment_method",
        "payment_status",
        "amount"
    ]
)

# STEP 8: Remove negative payment amounts
df = df.filter(
    F.col("amount") >= 0
)

# STEP 9: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 10: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 11: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER PAYMENTS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - SHIPMENTS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/shipments.csv"

SILVER_TABLE = "workspace.ecommerce.silver_shipments"

print("=" * 65)
print("SILVER SHIPMENTS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate shipment IDs
df = df.dropDuplicates(["shipment_id"])

# STEP 4: Clean text fields
text_columns = ["carrier", "shipment_status"]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Standardize shipment status
df = df.withColumn(
    "shipment_status",
    F.initcap(F.col("shipment_status"))
)

# STEP 6: Convert shipment and delivery dates
df = (
    df
    .withColumn(
        "shipment_date",
        F.to_timestamp(
            F.col("shipment_date"),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "delivery_date",
        F.to_timestamp(
            F.col("delivery_date"),
            "yyyy-MM-dd"
        )
    )
)

# STEP 7: Remove records missing essential fields
df = df.dropna(
    subset=[
        "shipment_id",
        "order_id",
        "carrier",
        "shipment_date",
        "shipment_status"
    ]
)

# STEP 8: Remove invalid delivery dates
# Delivery date cannot be earlier than shipment date
df = df.filter(
    F.col("delivery_date").isNull()
    | (F.col("delivery_date") >= F.col("shipment_date"))
)

# STEP 9: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 10: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 11: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER SHIPMENTS TRANSFORMATION COMPLETED!")



# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - RETURNS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/returns.csv"

SILVER_TABLE = "workspace.ecommerce.silver_returns"

print("=" * 65)
print("SILVER RETURNS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate return IDs
df = df.dropDuplicates(["return_id"])

# STEP 4: Clean text fields
text_columns = ["return_type", "reason"]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Standardize return type
df = df.withColumn(
    "return_type",
    F.initcap(F.col("return_type"))
)

# STEP 6: Convert date and refund amount
df = (
    df
    .withColumn(
        "return_date",
        F.to_timestamp(
            F.col("return_date"),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "refund_amount",
        F.col("refund_amount").cast("double")
    )
)

# STEP 7: Remove records missing required fields
df = df.dropna(
    subset=[
        "return_id",
        "order_id",
        "return_type",
        "return_date",
        "refund_amount"
    ]
)

# STEP 8: Keep only recognized return types
# and non-negative refund amounts
df = df.filter(
    F.col("return_type").isin("Return", "Cancellation")
    & (F.col("refund_amount") >= 0)
)

# STEP 9: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 10: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 11: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()
silver_df.show(10, truncate=False)

print("\nSILVER RETURNS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS SILVER TRANSFORMATION - EVENTS
# ==========================================================

from pyspark.sql import functions as F

BRONZE_PATH = "/Volumes/workspace/ecommerce/bronze_volume/events.csv"

SILVER_TABLE = "workspace.ecommerce.silver_events"

print("=" * 65)
print("SILVER EVENTS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Bronze data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

initial_rows = df.count()

print("Bronze records:", initial_rows)

# STEP 2: Remove completely empty rows
df = df.dropna(how="all")

# STEP 3: Remove duplicate events
df = df.dropDuplicates(["event_id"])

# STEP 4: Normalize text columns
text_columns = [
    "event_type",
    "search_term"
]

for column in text_columns:
    df = df.withColumn(
        column,
        F.trim(F.col(column).cast("string"))
    )

# STEP 5: Normalize event ID
df = df.withColumn(
    "event_id",
    F.trim(F.col("event_id").cast("string"))
)

# STEP 6: Normalize customer and product IDs
# Convert numeric IDs to integer, then string.
# Invalid IDs become NULL.

for column in ["customer_id", "product_id"]:
    df = df.withColumn(
        column,
        F.when(
            F.col(column).cast("double").isNotNull(),
            F.col(column).cast("long").cast("string")
        ).otherwise(F.lit(None).cast("string"))
    )

# STEP 7: Standardize event type
df = df.withColumn(
    "event_type",
    F.lower(F.col("event_type"))
)

# STEP 8: Parse event timestamp
df = df.withColumn(
    "event_timestamp",
    F.to_timestamp(F.col("event_timestamp"))
)

# STEP 9: Convert empty strings to NULL
for column in df.columns:
    if dict(df.dtypes)[column] == "string":
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                F.lit(None).cast("string")
            ).otherwise(F.col(column))
        )

# STEP 10: Remove rows missing critical fields
df = df.dropna(
    subset=[
        "event_id",
        "event_timestamp",
        "event_type"
    ]
)

# STEP 11: Keep only supported event types
allowed_event_types = [
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "purchase"
]

df = df.filter(
    F.col("event_type").isin(allowed_event_types)
)

# STEP 12: Search events may have missing product IDs.
# Other event types retain the existing Pandas behavior:
# missing product IDs remain NULL rather than being removed.
df = df.withColumn(
    "product_id",
    F.when(
        F.col("event_type") == "search",
        F.col("product_id")
    ).otherwise(F.col("product_id"))
)

# STEP 13: Calculate record counts
cleaned_rows = df.count()

print("Silver records:", cleaned_rows)
print("Rows removed:", initial_rows - cleaned_rows)

# STEP 14: Save as managed Delta table
(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("\nSilver table created:", SILVER_TABLE)

# STEP 15: Verify stored table
silver_df = spark.table(SILVER_TABLE)

print("Stored records:", silver_df.count())

silver_df.printSchema()

silver_df.show(10, truncate=False)

print("\nEVENT TYPE DISTRIBUTION")

silver_df.groupBy("event_type").count().orderBy("event_type").show()

print("\nSILVER EVENTS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS GOLD TRANSFORMATION - FACT ORDERS
# ==========================================================

from pyspark.sql import functions as F

print("=" * 65)
print("GOLD FACT ORDERS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Silver Delta tables
orders = spark.table(
    "workspace.ecommerce.silver_orders"
)

customers = spark.table(
    "workspace.ecommerce.silver_customers"
)

print("Silver orders:", orders.count())
print("Silver customers:", customers.count())

# STEP 2: Select required customer columns
customers_selected = customers.select(
    "customer_id",
    "first_name",
    "last_name",
    "email"
)

# STEP 3: Create customer_name
customers_selected = customers_selected.withColumn(
    "customer_name",
    F.trim(
        F.concat_ws(
            " ",
            F.coalesce(F.col("first_name"), F.lit("")),
            F.coalesce(F.col("last_name"), F.lit(""))
        )
    )
)

# STEP 4: Keep required customer columns
customers_selected = customers_selected.select(
    "customer_id",
    "customer_name",
    "email"
)

# STEP 5: Validate many-to-one relationship
duplicate_customers = (
    customers_selected
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_customers > 0:
    raise ValueError(
        f"Found {duplicate_customers} duplicate customer IDs. "
        "Expected a many-to-one relationship."
    )

# STEP 6: Left join orders with customers
fact_orders = orders.join(
    customers_selected,
    on="customer_id",
    how="left"
)

# STEP 7: Select final Gold columns
fact_orders = fact_orders.select(
    "order_id",
    "customer_id",
    "customer_name",
    "email",
    "order_date",
    "order_status",
    "payment_method",
    "total_amount"
)

# STEP 8: Display row count
print("\nGold fact_orders records:", fact_orders.count())

# STEP 9: Save as managed Delta table
(
    fact_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.ecommerce.fact_orders")
)

print("\nGold table created: workspace.ecommerce.fact_orders")

# STEP 10: Verify stored table
gold_df = spark.table(
    "workspace.ecommerce.fact_orders"
)

print("Stored records:", gold_df.count())

print("\nGold fact_orders schema:")
gold_df.printSchema()

print("\nSample records:")
gold_df.show(10, truncate=False)

print("\nGOLD FACT ORDERS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS GOLD TRANSFORMATION - FACT ORDER ITEMS
# ==========================================================

from pyspark.sql import functions as F

print("=" * 65)
print("GOLD FACT ORDER ITEMS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Silver Delta tables
order_items = spark.table(
    "workspace.ecommerce.silver_order_items"
)

orders = spark.table(
    "workspace.ecommerce.silver_orders"
)

products = spark.table(
    "workspace.ecommerce.silver_products"
)

print("Silver order items:", order_items.count())
print("Silver orders:", orders.count())
print("Silver products:", products.count())

# STEP 2: Select required order attributes
orders_selected = orders.select(
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "payment_method"
)

# STEP 3: Select required product attributes
products_selected = products.select(
    "product_id",
    "product_name",
    "category",
    "brand"
)

# STEP 4: Validate many-to-one relationship for orders
duplicate_orders = (
    orders_selected
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_orders > 0:
    raise ValueError(
        f"Found {duplicate_orders} duplicate order IDs."
    )

# STEP 5: Validate many-to-one relationship for products
duplicate_products = (
    products_selected
    .groupBy("product_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_products > 0:
    raise ValueError(
        f"Found {duplicate_products} duplicate product IDs."
    )

# STEP 6: Join order items with orders
fact_order_items = order_items.join(
    orders_selected,
    on="order_id",
    how="left"
)

# STEP 7: Join result with products
fact_order_items = fact_order_items.join(
    products_selected,
    on="product_id",
    how="left"
)

# STEP 8: Calculate line-level revenue
fact_order_items = fact_order_items.withColumn(
    "line_amount",
    F.col("quantity") * F.col("unit_price")
)

# STEP 9: Arrange final Gold columns
fact_order_items = fact_order_items.select(
    "order_item_id",
    "order_id",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "brand",
    "quantity",
    "unit_price",
    "line_amount",
    "order_date",
    "order_status",
    "payment_method"
)

# STEP 10: Display record count
print(
    "\nGold fact_order_items records:",
    fact_order_items.count()
)

# STEP 11: Save as managed Delta table
(
    fact_order_items.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.ecommerce.fact_order_items"
    )
)

print(
    "\nGold table created: "
    "workspace.ecommerce.fact_order_items"
)

# STEP 12: Verify stored table
gold_df = spark.table(
    "workspace.ecommerce.fact_order_items"
)

print("Stored records:", gold_df.count())

print("\nGold fact_order_items schema:")
gold_df.printSchema()

print("\nSample records:")
gold_df.show(10, truncate=False)

print("\nGOLD FACT ORDER ITEMS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS GOLD TRANSFORMATION - DIM CUSTOMERS
# ==========================================================

from pyspark.sql import functions as F

print("=" * 65)
print("GOLD DIM CUSTOMERS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Silver customers
customers = spark.table(
    "workspace.ecommerce.silver_customers"
)

print("Silver customers:", customers.count())

# STEP 2: Select required customer columns
dim_customers = customers.select(
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "city",
    "state",
    "signup_date"
)

# STEP 3: Create business-friendly customer name
dim_customers = dim_customers.withColumn(
    "customer_name",
    F.trim(
        F.concat(
            F.coalesce(F.col("first_name"), F.lit("")),
            F.lit(" "),
            F.coalesce(F.col("last_name"), F.lit(""))
        )
    )
)

# STEP 4: Arrange columns in the required order
dim_customers = dim_customers.select(
    "customer_id",
    "customer_name",
    "first_name",
    "last_name",
    "email",
    "city",
    "state",
    "signup_date"
)

# STEP 5: Ensure one record per customer
dim_customers = dim_customers.dropDuplicates(
    ["customer_id"]
)

# STEP 6: Display record count
print(
    "\nGold dim_customers records:",
    dim_customers.count()
)

# STEP 7: Save as managed Delta table
(
    dim_customers.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.ecommerce.dim_customers"
    )
)

print(
    "\nGold table created: "
    "workspace.ecommerce.dim_customers"
)

# STEP 8: Verify stored table
gold_df = spark.table(
    "workspace.ecommerce.dim_customers"
)

print("Stored records:", gold_df.count())

print("\nGold dim_customers schema:")
gold_df.printSchema()

print("\nSample records:")
gold_df.show(10, truncate=False)

print("\nGOLD DIM CUSTOMERS TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS GOLD TRANSFORMATION - DIM PRODUCTS
# ==========================================================

from pyspark.sql import functions as F

print("=" * 65)
print("GOLD DIM PRODUCTS TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Silver products
products = spark.table(
    "workspace.ecommerce.silver_products"
)

print("Silver products:", products.count())

# STEP 2: Select required product columns
dim_products = products.select(
    "product_id",
    "product_name",
    "category",
    "brand",
    "price",
    "stock_quantity"
)

# STEP 3: Ensure one record per product
dim_products = dim_products.dropDuplicates(
    ["product_id"]
)

# STEP 4: Display record count
print(
    "\nGold dim_products records:",
    dim_products.count()
)

# STEP 5: Save as managed Delta table
(
    dim_products.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.ecommerce.dim_products"
    )
)

print(
    "\nGold table created: "
    "workspace.ecommerce.dim_products"
)

# STEP 6: Verify stored table
gold_df = spark.table(
    "workspace.ecommerce.dim_products"
)

print("Stored records:", gold_df.count())

print("\nGold dim_products schema:")
gold_df.printSchema()

print("\nSample records:")
gold_df.show(10, truncate=False)

print("\nGOLD DIM PRODUCTS TRANSFORMATION COMPLETED!")



# COMMAND ----------


# ==========================================================
# DATABRICKS GOLD TRANSFORMATION - DIM DATE
# ==========================================================

from pyspark.sql import functions as F

print("=" * 65)
print("GOLD DIM DATE TRANSFORMATION")
print("=" * 65)

# STEP 1: Read Silver orders
orders = spark.table(
    "workspace.ecommerce.silver_orders"
)

print("Silver orders:", orders.count())

# STEP 2: Find minimum and maximum order dates
date_bounds = orders.select(
    F.min(F.to_date("order_date")).alias("min_date"),
    F.max(F.to_date("order_date")).alias("max_date")
).first()

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]

if min_date is None or max_date is None:
    raise ValueError("No valid order dates found.")

print("Minimum order date:", min_date)
print("Maximum order date:", max_date)

# STEP 3: Generate continuous date range
dim_date = spark.sql(f"""
    SELECT explode(
        sequence(
            DATE '{min_date}',
            DATE '{max_date}',
            INTERVAL 1 DAY
        )
    ) AS date
""")

# STEP 4: Generate date key
dim_date = dim_date.withColumn(
    "date_key",
    F.date_format(
        F.col("date"),
        "yyyyMMdd"
    ).cast("integer")
)

# STEP 5: Extract year
dim_date = dim_date.withColumn(
    "year",
    F.year("date")
)

# STEP 6: Extract quarter
dim_date = dim_date.withColumn(
    "quarter",
    F.quarter("date")
)

# STEP 7: Extract month
dim_date = dim_date.withColumn(
    "month",
    F.month("date")
)

# STEP 8: Generate month name
dim_date = dim_date.withColumn(
    "month_name",
    F.date_format("date", "MMMM")
)

# STEP 9: Generate ISO week number
dim_date = dim_date.withColumn(
    "week",
    F.weekofyear("date")
)

# STEP 10: Extract day
dim_date = dim_date.withColumn(
    "day",
    F.dayofmonth("date")
)

# STEP 11: Generate day name
dim_date = dim_date.withColumn(
    "day_name",
    F.date_format("date", "EEEE")
)

# STEP 12: Identify weekends
# Spark dayofweek: Sunday = 1, Saturday = 7
dim_date = dim_date.withColumn(
    "is_weekend",
    F.dayofweek("date").isin(1, 7)
)

# STEP 13: Arrange final Gold columns
dim_date = dim_date.select(
    "date_key",
    "date",
    "year",
    "quarter",
    "month",
    "month_name",
    "week",
    "day",
    "day_name",
    "is_weekend"
)

# STEP 14: Display record count
print("\nGold dim_date records:", dim_date.count())

# STEP 15: Save as managed Delta table
(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.ecommerce.dim_date"
    )
)

print("\nGold table created: workspace.ecommerce.dim_date")

# STEP 16: Verify stored table
gold_df = spark.table(
    "workspace.ecommerce.dim_date"
)

print("Stored records:", gold_df.count())

print("\nGold dim_date schema:")
gold_df.printSchema()

print("\nFirst 10 dates:")
gold_df.orderBy("date").show(10, truncate=False)

print("\nLast 10 dates:")
gold_df.orderBy(F.col("date").desc()).show(10, truncate=False)

print("\nWeekend distribution:")
gold_df.groupBy("is_weekend").count().show()

print("\nGOLD DIM DATE TRANSFORMATION COMPLETED!")


# COMMAND ----------


# ==========================================================
# DATABRICKS MEDALLION TABLE VALIDATION
# ==========================================================

expected_tables = {
    "silver_customers": 1000,
    "silver_products": 200,
    "silver_orders": 5000,
    "silver_order_items": 14938,
    "silver_payments": 5000,
    "silver_shipments": 5000,
    "silver_returns": 600,
    "silver_events": 30000,
    "fact_orders": 5000,
    "fact_order_items": 14938,
    "dim_customers": 1000,
    "dim_products": 200,
    "dim_date": 731
}

print("=" * 75)
print("DATABRICKS MEDALLION TABLE VALIDATION")
print("=" * 75)

results = []

for table_name, expected_count in expected_tables.items():

    full_table_name = f"workspace.ecommerce.{table_name}"

    actual_count = spark.table(full_table_name).count()

    status = "PASS" if actual_count == expected_count else "FAIL"

    results.append(
        (table_name, expected_count, actual_count, status)
    )

    print(
        f"{table_name:<25} "
        f"Expected: {expected_count:<8} "
        f"Actual: {actual_count:<8} "
        f"{status}"
    )

passed = sum(1 for row in results if row[3] == "PASS")
failed = sum(1 for row in results if row[3] == "FAIL")

print("\n" + "=" * 75)
print("VALIDATION SUMMARY")
print("=" * 75)

print("Total tables:", len(results))
print("Passed:", passed)
print("Failed:", failed)

if failed == 0:
    print("\nALL 13 DATABRICKS TABLES VALIDATED SUCCESSFULLY!")
else:
    print("\nVALIDATION ISSUES FOUND. Please inspect failed tables.")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     YEAR(order_date) AS order_year,
# MAGIC     MONTH(order_date) AS order_month,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     ROUND(SUM(total_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders
# MAGIC GROUP BY
# MAGIC     YEAR(order_date),
# MAGIC     MONTH(order_date)
# MAGIC ORDER BY
# MAGIC     order_year,
# MAGIC     order_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     category,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC     ROUND(SUM(line_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(line_amount), 2) AS average_line_amount
# MAGIC FROM workspace.ecommerce.fact_order_items
# MAGIC GROUP BY category
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC     ROUND(SUM(line_amount), 2) AS total_revenue
# MAGIC FROM workspace.ecommerce.fact_order_items
# MAGIC GROUP BY
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     c.state,
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC     COUNT(DISTINCT f.customer_id) AS total_customers,
# MAGIC     ROUND(SUM(f.total_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(f.total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders f
# MAGIC JOIN workspace.ecommerce.dim_customers c
# MAGIC     ON f.customer_id = c.customer_id
# MAGIC GROUP BY c.state
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_status,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     ROUND(
# MAGIC         COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS order_percentage,
# MAGIC     ROUND(SUM(total_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN d.is_weekend = TRUE THEN 'Weekend'
# MAGIC         ELSE 'Weekday'
# MAGIC     END AS day_type,
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC     ROUND(SUM(f.total_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(f.total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders f
# MAGIC JOIN workspace.ecommerce.dim_date d
# MAGIC     ON f.order_date = d.date
# MAGIC GROUP BY
# MAGIC     CASE
# MAGIC         WHEN d.is_weekend = TRUE THEN 'Weekend'
# MAGIC         ELSE 'Weekday'
# MAGIC     END
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     ROUND(SUM(total_amount), 2) AS lifetime_value,
# MAGIC     ROUND(AVG(total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders
# MAGIC GROUP BY
# MAGIC     customer_id,
# MAGIC     customer_name
# MAGIC ORDER BY lifetime_value DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     ROUND(SUM(total_amount), 2) AS lifetime_value,
# MAGIC     ROUND(AVG(total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders
# MAGIC GROUP BY
# MAGIC     customer_id,
# MAGIC     customer_name
# MAGIC ORDER BY lifetime_value DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH monthly_revenue AS (
# MAGIC     SELECT
# MAGIC         DATE_TRUNC('MONTH', order_date) AS month,
# MAGIC         ROUND(SUM(total_amount), 2) AS revenue
# MAGIC     FROM workspace.ecommerce.fact_orders
# MAGIC     GROUP BY DATE_TRUNC('MONTH', order_date)
# MAGIC ),
# MAGIC revenue_growth AS (
# MAGIC     SELECT
# MAGIC         month,
# MAGIC         revenue,
# MAGIC         LAG(revenue) OVER (ORDER BY month) AS previous_month_revenue
# MAGIC     FROM monthly_revenue
# MAGIC )
# MAGIC SELECT
# MAGIC     DATE_FORMAT(month, 'yyyy-MM') AS month,
# MAGIC     revenue,
# MAGIC     previous_month_revenue,
# MAGIC     ROUND(
# MAGIC         100.0 * (revenue - previous_month_revenue)
# MAGIC         / NULLIF(previous_month_revenue, 0),
# MAGIC         2
# MAGIC     ) AS mom_growth_percentage
# MAGIC FROM revenue_growth
# MAGIC ORDER BY month;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH monthly_revenue AS (
# MAGIC     SELECT
# MAGIC         YEAR(order_date) AS order_year,
# MAGIC         MONTH(order_date) AS order_month,
# MAGIC         ROUND(SUM(total_amount), 2) AS revenue
# MAGIC     FROM workspace.ecommerce.fact_orders
# MAGIC     GROUP BY
# MAGIC         YEAR(order_date),
# MAGIC         MONTH(order_date)
# MAGIC ),
# MAGIC yearly_comparison AS (
# MAGIC     SELECT
# MAGIC         order_year,
# MAGIC         order_month,
# MAGIC         revenue,
# MAGIC         LAG(revenue, 12) OVER (
# MAGIC             ORDER BY order_year, order_month
# MAGIC         ) AS previous_year_revenue
# MAGIC     FROM monthly_revenue
# MAGIC )
# MAGIC SELECT
# MAGIC     order_year,
# MAGIC     order_month,
# MAGIC     revenue,
# MAGIC     previous_year_revenue,
# MAGIC     ROUND(
# MAGIC         100.0 * (revenue - previous_year_revenue)
# MAGIC         / NULLIF(previous_year_revenue, 0),
# MAGIC         2
# MAGIC     ) AS yoy_growth_percentage
# MAGIC FROM yearly_comparison
# MAGIC ORDER BY order_year, order_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_method,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     ROUND(
# MAGIC         COUNT(DISTINCT order_id) * 100.0 /
# MAGIC         SUM(COUNT(DISTINCT order_id)) OVER (),
# MAGIC         2
# MAGIC     ) AS order_percentage,
# MAGIC     ROUND(SUM(total_amount), 2) AS total_revenue,
# MAGIC     ROUND(AVG(total_amount), 2) AS average_order_value
# MAGIC FROM workspace.ecommerce.fact_orders
# MAGIC GROUP BY payment_method
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.category,
# MAGIC     COUNT(DISTINCT r.return_id) AS total_returns,
# MAGIC     COUNT(DISTINCT r.order_id) AS returned_orders
# MAGIC FROM workspace.ecommerce.silver_returns r
# MAGIC JOIN workspace.ecommerce.silver_orders o
# MAGIC     ON r.order_id = o.order_id
# MAGIC JOIN workspace.ecommerce.silver_order_items oi
# MAGIC     ON r.order_id = oi.order_id
# MAGIC JOIN workspace.ecommerce.silver_products p
# MAGIC     ON oi.product_id = p.product_id
# MAGIC GROUP BY p.category
# MAGIC ORDER BY total_returns DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     shipment_status,
# MAGIC     COUNT(*) AS total_shipments,
# MAGIC     ROUND(
# MAGIC         COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS shipment_percentage
# MAGIC FROM workspace.ecommerce.silver_shipments
# MAGIC GROUP BY shipment_status
# MAGIC ORDER BY total_shipments DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     carrier,
# MAGIC     COUNT(*) AS delivered_shipments,
# MAGIC     ROUND(
# MAGIC         AVG(
# MAGIC             DATEDIFF(
# MAGIC                 CAST(delivery_date AS DATE),
# MAGIC                 CAST(shipment_date AS DATE)
# MAGIC             )
# MAGIC         ), 2
# MAGIC     ) AS average_delivery_days,
# MAGIC     MIN(
# MAGIC         DATEDIFF(
# MAGIC             CAST(delivery_date AS DATE),
# MAGIC             CAST(shipment_date AS DATE)
# MAGIC         )
# MAGIC     ) AS minimum_delivery_days,
# MAGIC     MAX(
# MAGIC         DATEDIFF(
# MAGIC             CAST(delivery_date AS DATE),
# MAGIC             CAST(shipment_date AS DATE)
# MAGIC         )
# MAGIC     ) AS maximum_delivery_days
# MAGIC FROM workspace.ecommerce.silver_shipments
# MAGIC WHERE shipment_status = 'Delivered'
# MAGIC   AND delivery_date IS NOT NULL
# MAGIC   AND shipment_date IS NOT NULL
# MAGIC GROUP BY carrier
# MAGIC ORDER BY average_delivery_days ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH customer_orders AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT order_id) AS total_orders,
# MAGIC         SUM(total_amount) AS lifetime_value
# MAGIC     FROM workspace.ecommerce.fact_orders
# MAGIC     GROUP BY customer_id
# MAGIC )
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN total_orders = 1 THEN 'One-time Customer'
# MAGIC         WHEN total_orders BETWEEN 2 AND 5 THEN 'Repeat Customer (2-5 Orders)'
# MAGIC         ELSE 'Loyal Customer (6+ Orders)'
# MAGIC     END AS customer_segment,
# MAGIC     COUNT(*) AS total_customers,
# MAGIC     ROUND(
# MAGIC         COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS customer_percentage,
# MAGIC     ROUND(AVG(total_orders), 2) AS average_orders,
# MAGIC     ROUND(AVG(lifetime_value), 2) AS average_lifetime_value
# MAGIC FROM customer_orders
# MAGIC GROUP BY
# MAGIC     CASE
# MAGIC         WHEN total_orders = 1 THEN 'One-time Customer'
# MAGIC         WHEN total_orders BETWEEN 2 AND 5 THEN 'Repeat Customer (2-5 Orders)'
# MAGIC         ELSE 'Loyal Customer (6+ Orders)'
# MAGIC     END
# MAGIC ORDER BY average_orders;

# COMMAND ----------



# COMMAND ----------

