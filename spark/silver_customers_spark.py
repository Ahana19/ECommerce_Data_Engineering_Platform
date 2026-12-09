
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    to_date,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "customers.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_customers"
)


def transform_customers_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverCustomers")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER CUSTOMERS TRANSFORMATION")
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
    print("Original rows:", initial_rows)

    # STEP 2: Clean customer ID
    df = df.withColumn(
        "customer_id",
        trim(col("customer_id"))
    )

    # STEP 3: Remove duplicate customer IDs
    df = df.dropDuplicates(["customer_id"])

    # STEP 4: Clean text columns
    text_columns = [
        "first_name",
        "last_name",
        "city",
        "state",
    ]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    # STEP 5: Standardize email
    df = df.withColumn(
        "email",
        lower(trim(col("email")))
    )

    # STEP 6: Convert signup date
    df = df.withColumn(
        "signup_date",
        to_date(col("signup_date"))
    )

    # STEP 7: Remove invalid critical records
    df = df.dropna(
        subset=[
            "customer_id",
            "email",
            "signup_date",
        ]
    )

    cleaned_rows = df.count()

    print("\nSTEP 2: CLEANED DATA")
    print("Cleaned rows:", cleaned_rows)
    print("Rows removed:", initial_rows - cleaned_rows)

    # STEP 8: Save Spark output separately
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

    print("\nCUSTOMERS SILVER TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_customers_spark()
