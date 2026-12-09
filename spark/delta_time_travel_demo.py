
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DELTA_DIR = (
    PROJECT_ROOT
    / "data"
    / "delta"
    / "products"
)


def demonstrate_time_travel():

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaTimeTravel")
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
        print("DELTA LAKE TIME TRAVEL DEMO")
        print("=" * 65)

        # STEP 1: Read the current Delta table
        print("\nSTEP 1: CURRENT TABLE")

        current_data = (
            spark.read
            .format("delta")
            .load(str(DELTA_DIR))
        )

        print(f"Current record count: {current_data.count()}")

        # STEP 2: Read version 0
        print("\nSTEP 2: READ HISTORICAL VERSION 0")

        historical_data = (
            spark.read
            .format("delta")
            .option("versionAsOf", 0)
            .load(str(DELTA_DIR))
        )

        print(
            "Version 0 record count: "
            f"{historical_data.count()}"
        )

        historical_data.show(10, truncate=False)

        # STEP 3: Compare historical and current data
        print("\nSTEP 3: COMPARE TABLE VERSIONS")

        print(
            "Current version rows:",
            current_data.count()
        )

        print(
            "Historical version rows:",
            historical_data.count()
        )

        print("\nTIME TRAVEL DEMO COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    demonstrate_time_travel()
