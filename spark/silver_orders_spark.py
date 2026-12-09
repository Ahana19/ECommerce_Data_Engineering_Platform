
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    to_timestamp,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "orders.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_orders"
)


def transform_orders_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverOrders")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER ORDERS TRANSFORMATION")
    print("=" * 65)

    # STEP 1: Read Bronze data
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(BRONZE_FILE))
    )

    initial_rows = df.count()

    print("\nSTEP 1: BRONZE DATA")
    print("Bronze records:", initial_rows)

    # STEP 2: Remove completely empty rows
    df = df.dropna(how="all")

    # STEP 3: Remove duplicate orders
    df = df.dropDuplicates(["order_id"])

    # STEP 4: Clean text fields
    text_columns = [
        "order_status",
        "payment_method",
    ]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    # STEP 5: Standardize status and payment method
    df = (
        df
        .withColumn(
            "order_status",
            initcap(col("order_status"))
        )
        .withColumn(
            "payment_method",
            initcap(col("payment_method"))
        )
    )

    # STEP 6: Convert data types
    df = (
        df
        .withColumn(
            "order_date",
            to_timestamp(col("order_date"))
        )
        .withColumn(
            "total_amount",
            col("total_amount").cast("double")
        )
    )

    # STEP 7: Remove records with invalid critical fields
    df = df.dropna(
        subset=[
            "order_id",
            "customer_id",
            "order_date",
            "total_amount",
        ]
    )

    # STEP 8: Remove negative order amounts
    df = df.filter(
        col("total_amount") >= 0
    )

    cleaned_rows = df.count()

    print("\nSTEP 2: CLEANED DATA")
    print("Silver records:", cleaned_rows)
    print("Rows removed:", initial_rows - cleaned_rows)

    # STEP 9: Write Spark output separately
    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(str(OUTPUT_DIR))
    )

    print("\nSTEP 3: OUTPUT")
    print("Spark output directory:", OUTPUT_DIR)

    print("\nSTEP 4: SCHEMA")
    df.printSchema()

    print("\nSTEP 5: SAMPLE RECORDS")
    df.show(10, truncate=False)

    spark.stop()

    print("\nORDERS SILVER TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_orders_spark()
