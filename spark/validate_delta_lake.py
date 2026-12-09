
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DELTA_DIR = PROJECT_ROOT / "data" / "delta"

EXPECTED_COUNTS = {
    "silver_products": 200,
    "silver_customers": 1000,
    "silver_orders": 5000,
    "silver_order_items": 14938,
    "silver_payments": 5000,
    "silver_shipments": 5000,
    "silver_returns": 600,
    "silver_events": 30000,

    "gold_fact_orders": 5000,
    "gold_fact_order_items": 14938,
    "gold_dim_customers": 1000,
    "gold_dim_products": 200,
    "gold_dim_date": 731,
}


def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("ValidateDeltaLake")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def validate_delta_table(spark, table_name, expected_count):

    table_path = DELTA_DIR / table_name
    log_path = table_path / "_delta_log"

    print("\n" + "-" * 65)
    print(f"VALIDATING: {table_name.upper()}")
    print("-" * 65)

    if not table_path.exists():
        raise FileNotFoundError(
            f"Delta table does not exist: {table_path}"
        )

    if not log_path.exists():
        raise FileNotFoundError(
            f"Delta transaction log missing: {log_path}"
        )

    df = (
        spark.read
        .format("delta")
        .load(str(table_path))
    )

    actual_count = df.count()

    print(f"Expected records: {expected_count}")
    print(f"Actual records:   {actual_count}")
    print(f"Columns:          {len(df.columns)}")
    print("Delta log:        FOUND")

    if actual_count != expected_count:
        raise ValueError(
            f"Record count mismatch in {table_name}"
        )

    print("STATUS: PASSED")


def main():

    print("=" * 65)
    print("COMPLETE DELTA LAKE VALIDATION")
    print("=" * 65)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    passed = 0
    failed = 0

    try:

        for table_name, expected_count in EXPECTED_COUNTS.items():

            try:
                validate_delta_table(
                    spark,
                    table_name,
                    expected_count
                )
                passed += 1

            except Exception as error:
                failed += 1
                print(f"STATUS: FAILED - {error}")

        print("\n" + "=" * 65)
        print("DELTA LAKE VALIDATION SUMMARY")
        print("=" * 65)

        print(f"Total tables: {len(EXPECTED_COUNTS)}")
        print(f"Passed:       {passed}")
        print(f"Failed:       {failed}")

        if failed == 0:
            print("\nALL DELTA TABLES VALIDATED SUCCESSFULLY!")
        else:
            raise RuntimeError(
                "Some Delta tables failed validation."
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
