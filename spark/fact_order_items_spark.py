
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read directly from PySpark Silver outputs
SPARK_SILVER_DIR = PROJECT_ROOT / "data" / "spark"

ORDER_ITEMS_DIR = SPARK_SILVER_DIR / "silver_order_items"
ORDERS_DIR = SPARK_SILVER_DIR / "silver_orders"
PRODUCTS_DIR = SPARK_SILVER_DIR / "silver_products"

# Gold output directory
OUTPUT_DIR = SPARK_SILVER_DIR / "gold_fact_order_items"


def create_fact_order_items_spark():

    spark = (
        SparkSession.builder
        .appName("ECommerceGoldFactOrderItems")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 65)
        print("PYSPARK GOLD FACT ORDER ITEMS")
        print("=" * 65)

        # STEP 1: Verify Spark Silver input directories
        input_directories = {
            "Order items": ORDER_ITEMS_DIR,
            "Orders": ORDERS_DIR,
            "Products": PRODUCTS_DIR
        }

        for dataset_name, directory in input_directories.items():
            if not directory.is_dir():
                raise FileNotFoundError(
                    f"Spark Silver {dataset_name} directory not found: "
                    f"{directory}"
                )

        # STEP 2: Read Spark Silver datasets
        order_items = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(ORDER_ITEMS_DIR))
        )

        orders = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(ORDERS_DIR))
        )

        products = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(PRODUCTS_DIR))
        )

        print("\nSTEP 1: PYSPARK SILVER DATA")
        print("Order items:", order_items.count())
        print("Orders:", orders.count())
        print("Products:", products.count())

        # STEP 3: Select required order attributes
        orders = orders.select(
            "order_id",
            "customer_id",
            "order_date",
            "order_status",
            "payment_method"
        )

        # STEP 4: Select required product attributes
        products = products.select(
            "product_id",
            "product_name",
            "category",
            "brand"
        )

        # STEP 5: Join order items with orders
        fact_order_items = order_items.join(
            orders,
            on="order_id",
            how="left"
        )

        # STEP 6: Join result with products
        fact_order_items = fact_order_items.join(
            products,
            on="product_id",
            how="left"
        )

        # STEP 7: Calculate line-level revenue
        fact_order_items = fact_order_items.withColumn(
            "line_amount",
            col("quantity").cast("double")
            * col("unit_price").cast("double")
        )

        # STEP 8: Arrange final columns
        fact_order_items = fact_order_items.select(
            "order_item_id",
            "order_id",
            "customer_id",
            "product_id",
            "product_name",
            "category",
            "brand",
            "quantity",
            "unit_price",
            "line_amount",
            "order_date",
            "order_status",
            "payment_method"
        )

        total_rows = fact_order_items.count()

        print("\nSTEP 2: GOLD FACT ORDER ITEMS")
        print("Rows written:", total_rows)

        print("\nSTEP 3: OUTPUT SCHEMA")
        fact_order_items.printSchema()

        print("\nSTEP 4: SAMPLE RECORDS")
        fact_order_items.show(10, truncate=False)

        print("\nSTEP 5: CATEGORY REVENUE")
        fact_order_items.groupBy("category").agg(
            {"line_amount": "sum"}
        ).orderBy("category").show()

        # STEP 9: Write Spark Gold output
        (
            fact_order_items.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_DIR))
        )

        print("\nSTEP 6: OUTPUT")
        print("Spark Gold directory:", OUTPUT_DIR)

        print("\nFACT ORDER ITEMS TRANSFORMATION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    create_fact_order_items_spark()
