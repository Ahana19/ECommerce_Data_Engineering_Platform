
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"
DELTA_DIR = PROJECT_ROOT / "data" / "delta"

DATASETS = [
    "products",
    "customers",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
    "events",
]


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("SilverToDeltaLake")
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


def convert_silver_to_delta(spark, dataset):

    print("\n" + "=" * 65)
    print(f"CONVERTING SILVER {dataset.upper()} TO DELTA")
    print("=" * 65)

    input_path = SPARK_SILVER_DIR / f"silver_{dataset}"
    output_path = DELTA_DIR / f"silver_{dataset}"

    if not input_path.exists():
        raise FileNotFoundError(
            f"Spark Silver dataset not found: {input_path}"
        )

    # Read Spark Silver CSV output
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(str(input_path))
    )

    source_count = df.count()

    print(f"Source records: {source_count}")

    # Write as a Delta table
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(str(output_path))
    )

    # Read the Delta table back
    delta_df = (
        spark.read
        .format("delta")
        .load(str(output_path))
    )

    delta_count = delta_df.count()

    print(f"Delta records: {delta_count}")
    print(f"Delta location: {output_path}")

    if source_count != delta_count:
        raise ValueError(
            f"Record count mismatch for {dataset}"
        )

    print(f"{dataset.upper()} CONVERSION SUCCESSFUL")


def main():

    print("=" * 65)
    print("SILVER TO DELTA LAKE PIPELINE")
    print("=" * 65)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        for dataset in DATASETS:
            convert_silver_to_delta(spark, dataset)

        print("\n" + "=" * 65)
        print("ALL SILVER DATASETS CONVERTED TO DELTA")
        print("=" * 65)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
