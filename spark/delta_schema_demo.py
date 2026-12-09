
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, max as spark_max

from delta import configure_spark_with_delta_pip


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_DIR = PROJECT_ROOT / "data" / "delta" / "products"

DEMO_DIR = PROJECT_ROOT / "data" / "delta" / "products_schema_demo"


def demonstrate_schema_evolution():

    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Source Delta table not found: {SOURCE_DIR}"
        )

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaSchemaEvolution")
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
        print("DELTA LAKE SCHEMA ENFORCEMENT AND EVOLUTION")
        print("=" * 65)

        # STEP 1: Create an independent Delta table
        print("\nSTEP 1: CREATING DELTA TABLE")

        products = (
            spark.read
            .format("delta")
            .load(str(SOURCE_DIR))
        )

        (
            products.write
            .format("delta")
            .mode("overwrite")
            .save(str(DEMO_DIR))
        )

        print("Initial records:", products.count())
        print("\nOriginal schema:")
        products.printSchema()

        # STEP 2: Prepare incoming data with a new column
        print("\nSTEP 2: PREPARING DATA WITH A NEW COLUMN")

        max_product_id = (
            products
            .agg(spark_max("product_id").alias("max_id"))
            .first()["max_id"]
        )

        new_product = (
            products
            .filter(col("product_id") == 1)
            .withColumn(
                "product_id",
                lit(max_product_id + 1).cast(
                    products.schema["product_id"].dataType
                )
            )
            .withColumn(
                "quality_status",
                when(col("price") >= 1000, lit("Premium"))
                .otherwise(lit("Standard"))
            )
        )

        new_product.show(truncate=False)

        # STEP 3: Test schema enforcement
        print("\nSTEP 3: TESTING SCHEMA ENFORCEMENT")

        try:
            (
                new_product.write
                .format("delta")
                .mode("append")
                .save(str(DEMO_DIR))
            )

            print("Unexpected: schema mismatch was accepted.")

        except Exception as error:
            print("Schema enforcement worked!")
            print("Delta Lake rejected the incoming schema.")
            print(f"Error type: {type(error).__name__}")

        # STEP 4: Enable schema evolution
        print("\nSTEP 4: ENABLING SCHEMA EVOLUTION")

        (
            new_product.write
            .format("delta")
            .option("mergeSchema", "true")
            .mode("append")
            .save(str(DEMO_DIR))
        )

        print("Schema evolution completed successfully.")

        # STEP 5: Verify the updated table
        print("\nSTEP 5: VERIFYING UPDATED TABLE")

        updated_products = (
            spark.read
            .format("delta")
            .load(str(DEMO_DIR))
        )

        print("Final records:", updated_products.count())

        print("\nUpdated schema:")
        updated_products.printSchema()

        print("\nNew column values:")

        updated_products.filter(
            col("quality_status").isNotNull()
        ).show(truncate=False)

        # STEP 6: Inspect table history
        print("\nSTEP 6: TABLE HISTORY")

        from delta.tables import DeltaTable

        delta_table = DeltaTable.forPath(
            spark,
            str(DEMO_DIR)
        )

        delta_table.history().select(
            "version",
            "operation",
            "operationParameters"
        ).show(truncate=False)

        print("\nSCHEMA EVOLUTION DEMO COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    demonstrate_schema_evolution()
