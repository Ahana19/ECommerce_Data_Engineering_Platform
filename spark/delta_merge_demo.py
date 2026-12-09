
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, max as spark_max, concat
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_DIR = PROJECT_ROOT / "data" / "delta" / "products"

DEMO_DIR = PROJECT_ROOT / "data" / "delta" / "products_merge_demo"


def demonstrate_merge():

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaMerge")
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
        print("DELTA LAKE MERGE DEMO")
        print("=" * 65)

        # STEP 1: Create an independent target table
        print("\nSTEP 1: CREATING TARGET TABLE")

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

        target = DeltaTable.forPath(
            spark,
            str(DEMO_DIR)
        )

        print("Initial target records:", target.toDF().count())

        # STEP 2: Prepare source records dynamically
        print("\nSTEP 2: PREPARING SOURCE DATA")

        existing_product = (
            products
            .filter(col("product_id") == 1)
            .withColumn("price", col("price") + 50)
        )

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
                lit(max_product_id + 1).cast("long")
            )
            .withColumn(
                "product_name",
                concat(col("product_name"), lit(" New"))
            )
        )

        source_data = existing_product.unionByName(new_product)

        print("Source records prepared:", source_data.count())
        source_data.show(truncate=False)

        # STEP 3: Perform MERGE
        print("\nSTEP 3: PERFORMING MERGE")

        (
            target.alias("target")
            .merge(
                source_data.alias("source"),
                "target.product_id = source.product_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print("MERGE operation completed.")

        # STEP 4: Verify results
        print("\nSTEP 4: VERIFYING MERGE RESULTS")

        merged_data = (
            spark.read
            .format("delta")
            .load(str(DEMO_DIR))
        )

        print("Final target records:", merged_data.count())

        merged_data.filter(
            col("product_id").isin(1, max_product_id + 1)
        ).show(truncate=False)

        # STEP 5: Inspect transaction history
        print("\nSTEP 5: MERGE TRANSACTION HISTORY")

        target.history().select(
            "version",
            "operation",
            "operationMetrics"
        ).show(truncate=False)

        print("\nDELTA MERGE DEMO COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    demonstrate_merge()
