
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read directly from PySpark Silver output
SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"

PRODUCTS_DIR = SPARK_SILVER_DIR / "silver_products"

# Gold output directory
OUTPUT_DIR = SPARK_SILVER_DIR / "gold_dim_products"


def create_dim_products_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceGoldDimProducts")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 65)
        print("PYSPARK GOLD DIM PRODUCTS TRANSFORMATION")
        print("=" * 65)

        # STEP 1: Verify Spark Silver input
        if not PRODUCTS_DIR.is_dir():
            raise FileNotFoundError(
                f"Spark Silver products directory not found: "
                f"{PRODUCTS_DIR}"
            )

        # STEP 2: Read Spark Silver products
        products = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(PRODUCTS_DIR))
        )

        print(f"\nSpark Silver product records: {products.count()}")

        # STEP 3: Select required columns
        dim_products = products.select(
            "product_id",
            "product_name",
            "category",
            "brand",
            "price",
            "stock_quantity"
        )

        # STEP 4: Remove duplicate product IDs
        dim_products = dim_products.dropDuplicates(
            ["product_id"]
        )

        print(f"\nUnique products: {dim_products.count()}")

        # STEP 5: Display sample records
        print("\nSample records:")
        dim_products.show(5, truncate=False)

        print("\nSchema:")
        dim_products.printSchema()

        # STEP 6: Save Spark Gold output separately
        (
            dim_products
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_DIR))
        )

        print("\nSpark Gold dim_products created successfully.")
        print(f"Output location: {OUTPUT_DIR}")
        print(f"Rows written: {dim_products.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_dim_products_spark()
