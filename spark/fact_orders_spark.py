
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    trim,
    coalesce,
    lit
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read directly from PySpark Silver outputs
SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"

ORDERS_DIR = SPARK_SILVER_DIR / "silver_orders"
CUSTOMERS_DIR = SPARK_SILVER_DIR / "silver_customers"

# Gold output directory
OUTPUT_DIR = SPARK_SILVER_DIR / "gold_fact_orders"


def create_fact_orders_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceGoldFactOrders")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 65)
        print("PYSPARK GOLD FACT ORDERS")
        print("=" * 65)

        # STEP 1: Verify Spark Silver input directories
        if not ORDERS_DIR.is_dir():
            raise FileNotFoundError(
                f"Spark Silver orders directory not found: {ORDERS_DIR}"
            )

        if not CUSTOMERS_DIR.is_dir():
            raise FileNotFoundError(
                f"Spark Silver customers directory not found: {CUSTOMERS_DIR}"
            )

        # STEP 2: Read Spark Silver datasets
        orders = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(ORDERS_DIR))
        )

        customers = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(CUSTOMERS_DIR))
        )

        print("\nSTEP 1: PYSPARK SILVER DATA")
        print("Orders records:", orders.count())
        print("Customers records:", customers.count())

        # STEP 3: Select required customer columns
        customers = customers.select(
            "customer_id",
            "first_name",
            "last_name",
            "email"
        )

        # STEP 4: Create customer_name
        customers = customers.withColumn(
            "customer_name",
            trim(
                concat_ws(
                    " ",
                    coalesce(col("first_name"), lit("")),
                    coalesce(col("last_name"), lit(""))
                )
            )
        )

        customers = customers.select(
            "customer_id",
            "customer_name",
            "email"
        )

        # STEP 5: LEFT JOIN orders and customers
        fact_orders = orders.join(
            customers,
            on="customer_id",
            how="left"
        )

        # STEP 6: Select final fact table columns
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

        total_rows = fact_orders.count()

        print("\nSTEP 2: GOLD FACT ORDERS")
        print("Rows written:", total_rows)

        print("\nSTEP 3: OUTPUT SCHEMA")
        fact_orders.printSchema()

        print("\nSTEP 4: SAMPLE RECORDS")
        fact_orders.show(10, truncate=False)

        print("\nSTEP 5: ORDER STATUS DISTRIBUTION")
        fact_orders.groupBy("order_status").count().show()

        # STEP 7: Write Spark Gold output
        (
            fact_orders.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_DIR))
        )

        print("\nSTEP 6: OUTPUT")
        print("Spark Gold directory:", OUTPUT_DIR)

        print("\nFACT ORDERS TRANSFORMATION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_fact_orders_spark()
