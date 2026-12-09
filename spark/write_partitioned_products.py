
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


PROJECT_ROOT = Path(__file__).resolve().parent.parent

PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"
OUTPUT_DIR = PROJECT_ROOT / "data" / "spark" / "partitioned_products"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommercePartitionedParquet")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 70)
    print("PYSPARK PARTITIONED PARQUET STORAGE")
    print("=" * 70)

    # STEP 1: Read Silver products
    products_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    print("\nSTEP 1: ORIGINAL DATA")
    print("Total products:", products_df.count())

    # STEP 2: Write data as partitioned Parquet
    (
        products_df
        .write
        .mode("overwrite")
        .partitionBy("category")
        .parquet(str(OUTPUT_DIR))
    )

    print("\nSTEP 2: PARQUET WRITE COMPLETED")
    print("Output directory:", OUTPUT_DIR)

    # STEP 3: Read partitioned Parquet
    parquet_df = spark.read.parquet(str(OUTPUT_DIR))

    print("\nSTEP 3: READ PARQUET DATA")
    parquet_df.show(10, truncate=False)

    print("Total records:", parquet_df.count())

    # STEP 4: Display schema
    print("\nSTEP 4: PARQUET SCHEMA")
    parquet_df.printSchema()

    # STEP 5: Filter a specific category
    electronics_df = parquet_df.filter(
        col("category") == "Electronics"
    )

    print("\nSTEP 5: ELECTRONICS PRODUCTS")
    electronics_df.show(10, truncate=False)

    print("Electronics product count:", electronics_df.count())

    # STEP 6: Examine partition pruning
    print("\nSTEP 6: EXECUTION PLAN")
    electronics_df.explain(mode="formatted")

    spark.stop()


if __name__ == "__main__":
    main()
