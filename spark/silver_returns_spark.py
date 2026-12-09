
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
    PROJECT_ROOT / "data" / "bronze" / "returns.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_returns"
)


def transform_returns_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverReturns")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER RETURNS TRANSFORMATION")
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

    # STEP 3: Remove duplicate return IDs
    df = df.dropDuplicates(["return_id"])

    # STEP 4: Clean text fields
    text_columns = ["return_type", "reason"]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    # STEP 5: Standardize return type
    df = df.withColumn(
        "return_type",
        initcap(col("return_type"))
    )

    # STEP 6: Convert date and refund amount
    df = (
        df
        .withColumn(
            "return_date",
            to_timestamp(col("return_date"))
        )
        .withColumn(
            "refund_amount",
            col("refund_amount").cast("double")
        )
    )

    # STEP 7: Remove records missing required fields
    df = df.dropna(
        subset=[
            "return_id",
            "order_id",
            "return_type",
            "return_date",
            "refund_amount",
        ]
    )

    # STEP 8: Keep recognized return types
    df = df.filter(
        col("return_type").isin(
            "Return",
            "Cancellation"
        )
        & (col("refund_amount") >= 0)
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

    print("\nSTEP 6: RETURN TYPE DISTRIBUTION")
    df.groupBy("return_type").count().show()

    spark.stop()

    print("\nRETURNS TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_returns_spark()
