
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, lit, trim, coalesce


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read directly from PySpark Silver output
SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"

CUSTOMERS_DIR = SPARK_SILVER_DIR / "silver_customers"

# Gold output directory
OUTPUT_DIR = SPARK_SILVER_DIR / "gold_dim_customers"


def create_dim_customers_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceGoldDimCustomers")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 65)
        print("PYSPARK GOLD DIM CUSTOMERS TRANSFORMATION")
        print("=" * 65)

        # STEP 1: Verify Spark Silver input
        if not CUSTOMERS_DIR.is_dir():
            raise FileNotFoundError(
                f"Spark Silver customers directory not found: "
                f"{CUSTOMERS_DIR}"
            )

        # STEP 2: Read Spark Silver customers
        customers = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(CUSTOMERS_DIR))
        )

        print(f"\nSpark Silver customer records: {customers.count()}")

        # STEP 3: Select required columns
        dim_customers = customers.select(
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        )

        # STEP 4: Create customer_name
        dim_customers = dim_customers.withColumn(
            "customer_name",
            trim(
                concat(
                    coalesce(col("first_name"), lit("")),
                    lit(" "),
                    coalesce(col("last_name"), lit(""))
                )
            )
        )

        # STEP 5: Arrange columns
        dim_customers = dim_customers.select(
            "customer_id",
            "customer_name",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        )

        # STEP 6: Remove duplicate customer IDs
        dim_customers = dim_customers.dropDuplicates(
            ["customer_id"]
        )

        print(f"\nUnique customers: {dim_customers.count()}")

        # STEP 7: Display sample records
        print("\nSample records:")
        dim_customers.show(5, truncate=False)

        print("\nSchema:")
        dim_customers.printSchema()

        # STEP 8: Save Spark Gold output separately
        (
            dim_customers
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_DIR))
        )

        print("\nSpark Gold dim_customers created successfully.")
        print(f"Output location: {OUTPUT_DIR}")
        print(f"Rows written: {dim_customers.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_dim_customers_spark()
