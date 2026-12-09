
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "order_items.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_order_items"
)


def transform_order_items_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverOrderItems")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER ORDER ITEMS TRANSFORMATION")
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

    # STEP 3: Remove duplicate item IDs
    df = df.dropDuplicates(["order_item_id"])

    # STEP 4: Convert numeric fields
    numeric_columns = [
        "quantity",
        "unit_price",
        "total_price",
    ]

    for column_name in numeric_columns:
        df = df.withColumn(
            column_name,
            col(column_name).cast("double")
        )

    # STEP 5: Remove rows missing required values
    df = df.dropna(
        subset=[
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_price",
        ]
    )

    # STEP 6: Keep valid quantities and non-negative prices
    df = df.filter(
        (col("quantity") > 0)
        & (col("unit_price") >= 0)
        & (col("total_price") >= 0)
    )

    # STEP 7: Standardize quantity as integer
    df = df.withColumn(
        "quantity",
        col("quantity").cast("int")
    )

    cleaned_rows = df.count()

    print("\nSTEP 2: CLEANED DATA")
    print("Silver records:", cleaned_rows)
    print("Rows removed:", initial_rows - cleaned_rows)

    # STEP 8: Write to a separate Spark directory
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

    print("\nORDER ITEMS TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_order_items_spark()
