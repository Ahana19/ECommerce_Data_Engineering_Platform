
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    to_timestamp,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "shipments.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "spark" / "silver_shipments"
)


def transform_shipments_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverShipments")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER SHIPMENTS TRANSFORMATION")
    print("=" * 65)

    # STEP 1: Read Bronze data
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(BRONZE_FILE))
    )

    initial_rows = df.count()

    print("\nSTEP 1: BRONZE DATA")
    print("Bronze records:", initial_rows)

    # STEP 2: Remove completely empty rows
    df = df.dropna(how="all")

    # STEP 3: Remove duplicate shipment IDs
    df = df.dropDuplicates(["shipment_id"])

    # STEP 4: Clean text fields
    text_columns = ["carrier", "shipment_status"]

    for column_name in text_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    # STEP 5: Standardize shipment status
    df = df.withColumn(
        "shipment_status",
        initcap(col("shipment_status"))
    )

    # STEP 6: Convert shipment and delivery dates
    df = (
        df
        .withColumn(
            "shipment_date",
            to_timestamp(col("shipment_date"))
        )
        .withColumn(
            "delivery_date",
            to_timestamp(col("delivery_date"))
        )
    )

    # STEP 7: Remove records missing essential fields
    df = df.dropna(
        subset=[
            "shipment_id",
            "order_id",
            "carrier",
            "shipment_date",
            "shipment_status",
        ]
    )

    # STEP 8: Remove invalid delivery dates
    df = df.filter(
        col("delivery_date").isNull()
        | (col("delivery_date") >= col("shipment_date"))
    )

    cleaned_rows = df.count()

    print("\nSTEP 2: CLEANED DATA")
    print("Silver records:", cleaned_rows)
    print("Rows removed:", initial_rows - cleaned_rows)

    # STEP 9: Write Spark output separately
    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(str(OUTPUT_DIR))
    )

    print("\nSTEP 3: OUTPUT")
    print("Spark output directory:", OUTPUT_DIR)

    print("\nSTEP 4: SCHEMA")
    df.printSchema()

    print("\nSTEP 5: SAMPLE RECORDS")
    df.show(10, truncate=False)

    spark.stop()

    print("\nSHIPMENTS TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_shipments_spark()
