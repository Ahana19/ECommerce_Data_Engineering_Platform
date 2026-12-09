
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, round


PROJECT_ROOT = Path(__file__).resolve().parent.parent
PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommerceProductTransformations")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK DATAFRAME TRANSFORMATIONS")
    print("=" * 65)

    # STEP 1: Read the Silver products dataset
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    print("\nSTEP 1: ORIGINAL PRODUCT DATA")
    df.show(5, truncate=False)

    # STEP 2: Select specific columns
    selected_df = df.select(
        "product_id",
        "product_name",
        "category",
        "price"
    )

    print("\nSTEP 2: SELECTED COLUMNS")
    selected_df.show(5, truncate=False)

    # STEP 3: Filter products priced above 1000
    expensive_df = df.filter(col("price") > 1000)

    print("\nSTEP 3: PRODUCTS PRICED ABOVE 1000")
    expensive_df.show(10, truncate=False)

    print("Products above 1000:", expensive_df.count())

    # STEP 4: Create a new product value category
    categorized_df = df.withColumn(
        "price_category",
        when(col("price") >= 1500, "Premium")
        .when(col("price") >= 750, "Mid-Range")
        .otherwise("Budget")
    )

    print("\nSTEP 4: PRODUCT PRICE CATEGORIES")
    categorized_df.select(
        "product_id",
        "product_name",
        "price",
        "price_category"
    ).show(10, truncate=False)

    # STEP 5: Sort products by price (highest first)
    sorted_df = df.orderBy(col("price").desc())

    print("\nSTEP 5: TOP 10 MOST EXPENSIVE PRODUCTS")
    sorted_df.select(
        "product_id",
        "product_name",
        "price"
    ).show(10, truncate=False)

    # STEP 6: Calculate average product price
    average_price = df.select(
        round(avg("price"), 2).alias("average_price")
    )

    print("\nSTEP 6: AVERAGE PRODUCT PRICE")
    average_price.show()

    print("\nTOTAL PRODUCTS PROCESSED:", df.count())

    spark.stop()


if __name__ == "__main__":
    main()
