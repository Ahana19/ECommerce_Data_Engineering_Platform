
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_DIR = PROJECT_ROOT / "data" / "delta" / "products"

DEMO_DIR = PROJECT_ROOT / "data" / "delta" / "products_demo"


def demonstrate_update_delete():

    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Source Delta table not found: {SOURCE_DIR}"
        )

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaUpdateDelete")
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
        print("DELTA LAKE UPDATE AND DELETE DEMO")
        print("=" * 65)

        # STEP 1: Create an independent demonstration table
        print("\nSTEP 1: CREATING DEMO TABLE")

        source_data = (
            spark.read
            .format("delta")
            .load(str(SOURCE_DIR))
        )

        (
            source_data.write
            .format("delta")
            .mode("overwrite")
            .save(str(DEMO_DIR))
        )

        print(f"Demo table created: {DEMO_DIR}")

        delta_table = DeltaTable.forPath(
            spark,
            str(DEMO_DIR)
        )

        print(
            "Initial records:",
            spark.read.format("delta").load(str(DEMO_DIR)).count()
        )

        # STEP 2: UPDATE product price
        print("\nSTEP 2: UPDATE OPERATION")

        print("Product before update:")

        delta_table.toDF().filter(
            "product_id = 1"
        ).show(truncate=False)

        delta_table.update(
            condition="product_id = 1",
            set={
                "price": "price + 100"
            }
        )

        print("Product after update:")

        delta_table.toDF().filter(
            "product_id = 1"
        ).show(truncate=False)

        # STEP 3: DELETE a product
        print("\nSTEP 3: DELETE OPERATION")

        print("Records before deletion:", delta_table.toDF().count())

        delta_table.delete(
            condition="product_id = 2"
        )

        print("Records after deletion:", delta_table.toDF().count())

        print("Checking deleted product:")

        delta_table.toDF().filter(
            "product_id = 2"
        ).show()

        # STEP 4: Inspect transaction history
        print("\nSTEP 4: UPDATED TABLE HISTORY")

        delta_table.history().select(
            "version",
            "operation",
            "operationParameters"
        ).show(truncate=False)

        print("\nUPDATE AND DELETE DEMO COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    demonstrate_update_delete()
