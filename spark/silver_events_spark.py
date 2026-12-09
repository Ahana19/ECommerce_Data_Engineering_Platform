
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    to_timestamp,
    regexp_replace
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_FILE = PROJECT_ROOT / "data" / "bronze" / "events.csv"

OUTPUT_DIR = PROJECT_ROOT / "data" / "spark" / "silver_events"


def normalize_id(column_name):
    """
    Convert numeric IDs into integer-like strings.
    Example: 123.0 becomes 123.
    Invalid numeric values become null.
    """
    numeric_column = col(column_name).cast("double")

    return (
        numeric_column
        .cast("long")
        .cast("string")
    )


def transform_events_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceSilverEvents")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("PYSPARK SILVER EVENTS TRANSFORMATION")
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

    # STEP 2: Remove empty rows and duplicate events
    df = df.dropna(how="all")

    if "event_id" in df.columns:
        df = df.dropDuplicates(["event_id"])

    # STEP 3: Normalize text columns
    for column_name in ["event_type", "search_term"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                trim(col(column_name))
            )

    # STEP 4: Normalize IDs
    if "event_id" in df.columns:
        df = df.withColumn(
            "event_id",
            trim(col("event_id"))
        )

    for column_name in ["customer_id", "product_id"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                normalize_id(column_name)
            )

    # STEP 5: Standardize event type
    df = df.withColumn(
        "event_type",
        lower(col("event_type"))
    )

    # STEP 6: Parse timestamp
    df = df.withColumn(
        "event_timestamp",
        to_timestamp(col("event_timestamp"))
    )

    # STEP 7: Convert empty strings into null values
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                col(column_name)
            )

            df = df.withColumn(
                column_name,
                __import__("pyspark.sql.functions", fromlist=["when"]).when(
                    trim(col(column_name)) == "",
                    None
                ).otherwise(col(column_name))
            )

    # STEP 8: Remove rows missing critical fields
    required_columns = [
        "event_id",
        "event_timestamp",
        "event_type"
    ]

    df = df.dropna(subset=required_columns)

    # STEP 9: Keep only supported event types
    allowed_event_types = [
        "product_view",
        "search",
        "add_to_cart",
        "remove_from_cart",
        "purchase"
    ]

    df = df.filter(
        col("event_type").isin(allowed_event_types)
    )

    # STEP 10: Preserve search events without product IDs
    # Other event types are retained only when their
    # product_id is valid, matching the original logic.
    df = df.filter(
        (col("event_type") == "search")
        | col("product_id").isNotNull()
    )

    cleaned_rows = df.count()

    print("\nSTEP 2: CLEANED DATA")
    print("Silver records:", cleaned_rows)
    print("Rows removed:", initial_rows - cleaned_rows)

    # STEP 11: Write to a separate Spark directory
    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(str(OUTPUT_DIR))

    print("\nSTEP 3: OUTPUT")
    print("Spark output directory:", OUTPUT_DIR)

    print("\nSTEP 4: SCHEMA")
    df.printSchema()

    print("\nSTEP 5: SAMPLE RECORDS")
    df.show(10, truncate=False)

    print("\nSTEP 6: EVENT TYPE DISTRIBUTION")
    df.groupBy("event_type").count().orderBy("event_type").show()

    spark.stop()

    print("\nEVENTS TRANSFORMATION COMPLETED")


if __name__ == "__main__":
    transform_events_spark()
