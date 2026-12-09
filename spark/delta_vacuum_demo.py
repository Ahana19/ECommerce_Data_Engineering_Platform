
from pathlib import Path
import shutil

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_DIR = PROJECT_ROOT / "data" / "delta" / "products"
DEMO_DIR = PROJECT_ROOT / "data" / "delta" / "products_vacuum_demo"


def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("DeltaVacuumDemo")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # Safe demonstration: retain the default 7-day
        # minimum retention enforcement.
        .config(
            "spark.databricks.delta.retentionDurationCheck.enabled",
            "true"
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def main():

    print("=" * 65)
    print("DELTA LAKE VACUUM DEMONSTRATION")
    print("=" * 65)

    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Source Delta table not found: {SOURCE_DIR}"
        )

    # Remove only the previous isolated demo table.
    if DEMO_DIR.exists():
        shutil.rmtree(DEMO_DIR)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("\nSTEP 1: CREATE DEMO TABLE")

        source_df = (
            spark.read
            .format("delta")
            .load(str(SOURCE_DIR))
        )

        source_count = source_df.count()

        print(f"Source product records: {source_count}")

        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .save(str(DEMO_DIR))
        )

        delta_table = DeltaTable.forPath(
            spark,
            str(DEMO_DIR)
        )

        print("\nSTEP 2: UPDATE A PRODUCT")

        delta_table.update(
            condition="product_id = 1",
            set={"price": "price + 100"}
        )

        print("Product updated successfully.")

        print("\nSTEP 3: DELETE A PRODUCT")

        delta_table.delete(
            condition="product_id = 2"
        )

        print("Product deleted successfully.")

        current_count = (
            spark.read
            .format("delta")
            .load(str(DEMO_DIR))
            .count()
        )

        print(f"Current records: {current_count}")

        print("\nSTEP 4: CHECK DELTA HISTORY")

        history_df = delta_table.history()

        history_df.select(
            "version",
            "operation"
        ).show(truncate=False)

        print("\nSTEP 5: RUN VACUUM")

        # Uses the safe default retention period of 7 days.
        # This demo table has just been created, so VACUUM
        # is not expected to remove its recently obsolete files.
        removed_files = delta_table.vacuum()

        print(f"VACUUM completed.")
        print(f"Files removed: {len(removed_files)}")

        print("\nSTEP 6: VERIFY CURRENT DATA")

        final_df = (
            spark.read
            .format("delta")
            .load(str(DEMO_DIR))
        )

        print(f"Final records: {final_df.count()}")
        print("VACUUM DEMONSTRATION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
