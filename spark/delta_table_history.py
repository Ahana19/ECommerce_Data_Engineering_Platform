
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DELTA_DIR = (
    PROJECT_ROOT
    / "data"
    / "delta"
    / "products"
)


def explore_delta_history():

    if not DELTA_DIR.exists():
        raise FileNotFoundError(
            f"Delta table not found: {DELTA_DIR}"
        )

    builder = (
        SparkSession.builder
        .appName("ECommerceDeltaHistory")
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
        print("DELTA LAKE TABLE HISTORY")
        print("=" * 65)

        # STEP 1: Load existing Delta table
        print("\nSTEP 1: LOADING DELTA TABLE")

        delta_table = DeltaTable.forPath(
            spark,
            str(DELTA_DIR)
        )

        print("Delta table loaded successfully.")

        # STEP 2: Display table history
        print("\nSTEP 2: TABLE HISTORY")

        history = delta_table.history()

        history.select(
            "version",
            "timestamp",
            "operation",
            "operationParameters",
            "operationMetrics"
        ).show(truncate=False)

        # STEP 3: Display current version
        print("\nSTEP 3: CURRENT TABLE VERSION")

        current_version = (
            history
            .selectExpr("MAX(version) AS current_version")
            .first()["current_version"]
        )

        print(f"Current Delta table version: {current_version}")

        # STEP 4: Display transaction log files
        print("\nSTEP 4: TRANSACTION LOG FILES")

        log_dir = DELTA_DIR / "_delta_log"

        for file in sorted(log_dir.iterdir()):
            print(file.name)

        print("\nDELTA HISTORY EXPLORATION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    explore_delta_history()
