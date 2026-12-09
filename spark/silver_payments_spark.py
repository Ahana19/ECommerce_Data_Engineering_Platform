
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
    PROJECT_ROOT / "data" / "bronze" / "payments.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_payments"
)


def transform_payments_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverPayments")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER PAYMENTS TRANSFORMATION")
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

    # STEP 3: Remove duplicate payment IDs
    df = df.dropDuplicates(["payment_id"])

    # STEP 4: Clean text fields
    text_columns = [
        "payment_method",
        "payment_status",
        "transaction_id",
    ]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    # STEP 5: Standardize payment method and status
    df = (
        df
        .withColumn(
            "payment_method",
            initcap(col("payment_method"))
        )
        .withColumn(
            "payment_status",
            initcap(col("payment_status"))
        )
    )

    # STEP 6: Convert date and amount
    df = (
        df
        .withColumn(
            "payment_date",
            to_timestamp(col("payment_date"))
        )
        .withColumn(
            "amount",
            col("amount").cast("double")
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
            "amount",
        ]
    )

    # STEP 8: Remove negative payment amounts
    df = df.filter(
        col("amount") >= 0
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

    print("\nPAYMENTS TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_payments_spark()
