
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    min as spark_min,
    max as spark_max,
    sequence,
    explode,
    date_format,
    year,
    quarter,
    month,
    dayofmonth,
    dayofweek,
    weekofyear
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read directly from PySpark Silver output
SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"

ORDERS_DIR = SPARK_SILVER_DIR / "silver_orders"

# Gold output directory
OUTPUT_DIR = SPARK_SILVER_DIR / "gold_dim_date"


def create_dim_date_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceGoldDimDate")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 65)
        print("PYSPARK GOLD DIM DATE TRANSFORMATION")
        print("=" * 65)

        # STEP 1: Verify Spark Silver input
        if not ORDERS_DIR.is_dir():
            raise FileNotFoundError(
                f"Spark Silver orders directory not found: "
                f"{ORDERS_DIR}"
            )

        # STEP 2: Read Spark Silver orders
        orders = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(ORDERS_DIR))
        )

        print(f"\nSpark Silver order records: {orders.count()}")

        # STEP 3: Parse order dates
        orders = orders.withColumn(
            "order_date",
            to_date(col("order_date"))
        )

        # STEP 4: Find minimum and maximum dates
        date_bounds = orders.agg(
            spark_min("order_date").alias("min_date"),
            spark_max("order_date").alias("max_date")
        ).first()

        min_date = date_bounds["min_date"]
        max_date = date_bounds["max_date"]

        if min_date is None or max_date is None:
            raise ValueError("No valid order dates found.")

        print(f"\nMinimum date: {min_date}")
        print(f"Maximum date: {max_date}")

        # STEP 5: Generate continuous date range
        dates = spark.sql(
            f"""
            SELECT explode(
                sequence(
                    DATE('{min_date}'),
                    DATE('{max_date}'),
                    INTERVAL 1 DAY
                )
            ) AS date
            """
        )

        # STEP 6: Create date attributes
        dim_date = dates.withColumn(
            "date_key",
            date_format(col("date"), "yyyyMMdd").cast("integer")
        )

        dim_date = dim_date.withColumn(
            "year", year(col("date"))
        )

        dim_date = dim_date.withColumn(
            "quarter", quarter(col("date"))
        )

        dim_date = dim_date.withColumn(
            "month", month(col("date"))
        )

        dim_date = dim_date.withColumn(
            "month_name", date_format(col("date"), "MMMM")
        )

        # ISO week numbering
        dim_date = dim_date.withColumn(
            "week", weekofyear(col("date"))
        )

        dim_date = dim_date.withColumn(
            "day", dayofmonth(col("date"))
        )

        dim_date = dim_date.withColumn(
            "day_name", date_format(col("date"), "EEEE")
        )

        # Sunday = 1, Saturday = 7
        # Weekend means Saturday or Sunday
        dim_date = dim_date.withColumn(
            "is_weekend",
            col("date").isNotNull()
            & (
                (dayofweek(col("date")) == 1)
                | (dayofweek(col("date")) == 7)
            )
        )

        # STEP 7: Arrange columns
        dim_date = dim_date.select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "week",
            "day",
            "day_name",
            "is_weekend"
        )

        print(f"\nCalendar records: {dim_date.count()}")

        print("\nSample records:")
        dim_date.show(10, truncate=False)

        print("\nSchema:")
        dim_date.printSchema()

        # STEP 8: Save Spark Gold output separately
        (
            dim_date
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_DIR))
        )

        print("\nSpark Gold dim_date created successfully.")
        print(f"Output location: {OUTPUT_DIR}")
        print(f"Rows written: {dim_date.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_dim_date_spark()
