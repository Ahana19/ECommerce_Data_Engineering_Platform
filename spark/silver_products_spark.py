
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    when,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "products.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_products"
)


def transform_products_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverProducts")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER PRODUCTS TRANSFORMATION")
    print("=" * 65)

    # STEP 1: Read Bronze data
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(BRONZE_FILE))
    )

    print("\nSTEP 1: BRONZE DATA")
    print("Bronze records:", df.count())

    # STEP 2: Remove completely empty rows
    df = df.dropna(how="all")

    # STEP 3: Remove duplicate product IDs
    df = df.dropDuplicates(["product_id"])

    # STEP 4: Clean text columns
    text_columns = [
        "product_name",
        "category",
        "brand",
    ]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name).cast("string"))
        )

    # STEP 5: Convert numeric columns
    df = (
        df
        .withColumn(
            "price",
            col("price").cast("double")
        )
        .withColumn(
            "stock_quantity",
            col("stock_quantity").cast("double")
        )
    )

    # STEP 6: Remove invalid critical records
    df = df.dropna(
        subset=[
            "product_id",
            "product_name",
            "category",
            "price",
        ]
    )

    # Treat empty text as invalid
    for column_name in [
        "product_name",
        "category",
    ]:
        df = df.filter(
            col(column_name) != ""
        )

    # STEP 7: Remove negative prices
    df = df.filter(
        col("price") >= 0
    )

    # STEP 8: Replace missing and negative stock with zero
    df = df.withColumn(
        "stock_quantity",
        when(
            col("stock_quantity").isNull()
            | (col("stock_quantity") < 0),
            0
        ).otherwise(
            col("stock_quantity")
        )
    )

    # Preserve integer stock values
    df = df.withColumn(
        "stock_quantity",
        col("stock_quantity").cast("integer")
    )

    print("\nSTEP 2: CLEANED SILVER DATA")
    print("Silver records:", df.count())

    # STEP 9: Save only to the Spark output directory
    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(str(OUTPUT_DIR))
    )

    print("\nSTEP 3: OUTPUT")
    print("Spark output directory:", OUTPUT_DIR)

    print("\nOriginal Pandas Silver file remains untouched:")
    print(PROJECT_ROOT / "data" / "silver" / "products.csv")

    print("\nSTEP 4: FINAL SCHEMA")
    df.printSchema()

    print("\nSTEP 5: SAMPLE RECORDS")
    df.show(10, truncate=False)

    spark.stop()

    print("\nPRODUCTS SILVER TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_products_spark()
