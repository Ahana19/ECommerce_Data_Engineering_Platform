
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_DIR = (
    PROJECT_ROOT
    / "data"
    / "spark"
    / "silver_products"
)

OUTPUT_DIR = (
    PROJECT_ROOT
    / "data"
    / "delta"
    / "products"
)


def create_delta_products():

    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Spark Silver products directory not found: {INPUT_DIR}"
        )

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaProducts")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        spark.sparkContext.setLogLevel("WARN")

        print("=" * 65)
        print("DELTA LAKE PRODUCTS DEMO")
        print("=" * 65)

        # STEP 1: Read Spark Silver products
        print("\nSTEP 1: READING SPARK SILVER PRODUCTS")

        products = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INPUT_DIR))
        )

        print(f"Silver product records: {products.count()}")
        products.printSchema()

        # STEP 2: Write data in Delta format
        print("\nSTEP 2: WRITING DELTA TABLE")

        (
            products.write
            .format("delta")
            .mode("overwrite")
            .save(str(OUTPUT_DIR))
        )

        print(f"Delta table saved at: {OUTPUT_DIR}")

        # STEP 3: Read the Delta table
        print("\nSTEP 3: READING DELTA TABLE")

        delta_products = (
            spark.read
            .format("delta")
            .load(str(OUTPUT_DIR))
        )

        print(f"Delta product records: {delta_products.count()}")

        delta_products.show(10, truncate=False)

        # STEP 4: Verify Delta table
        print("\nSTEP 4: VERIFYING DELTA TABLE")

        delta_log = OUTPUT_DIR / "_delta_log"

        if delta_log.exists():
            print("Delta transaction log: FOUND")
        else:
            raise RuntimeError("Delta transaction log was not created.")

        print("\nDELTA LAKE PRODUCTS DEMO COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_delta_products()
