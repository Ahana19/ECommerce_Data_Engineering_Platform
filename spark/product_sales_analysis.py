
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    round
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"
ORDER_ITEMS_FILE = PROJECT_ROOT / "data" / "silver" / "order_items.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommerceProductSalesAnalysis")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 70)
    print("PYSPARK PRODUCT SALES ANALYSIS")
    print("=" * 70)

    # STEP 1: Read products
    products_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    print("\nSTEP 1: PRODUCTS DATA")
    products_df.show(5)

    # STEP 2: Read order items
    order_items_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(ORDER_ITEMS_FILE))
    )

    print("\nSTEP 2: ORDER ITEMS DATA")
    order_items_df.show(5)

    # STEP 3: Join products and order items
    joined_df = order_items_df.join(
        products_df,
        on="product_id",
        how="inner"
    )

    print("\nSTEP 3: JOINED DATA")
    joined_df.select(
        "product_id",
        "product_name",
        "category",
        "quantity",
        "unit_price"
    ).show(10)

    print("Total joined records:", joined_df.count())

    # STEP 4: Calculate sales per product
    product_sales_df = (
        joined_df
        .groupBy("product_id", "product_name", "category")
        .agg(
            spark_sum("quantity").alias("total_quantity_sold"),
            round(
                spark_sum(col("quantity") * col("unit_price")), 2
            ).alias("total_sales")
        )
    )

    print("\nSTEP 4: PRODUCT-WISE SALES")
    product_sales_df.show(10, truncate=False)

    # STEP 5: Top 10 products by sales
    top_products_df = product_sales_df.orderBy(
        col("total_sales").desc()
    )

    print("\nSTEP 5: TOP 10 PRODUCTS BY SALES")
    top_products_df.show(10, truncate=False)

    # STEP 6: Category-wise sales
    category_sales_df = (
        product_sales_df
        .groupBy("category")
        .agg(
            round(spark_sum("total_sales"), 2).alias("category_revenue"),
            spark_sum("total_quantity_sold").alias("units_sold"),
            count("product_id").alias("number_of_products")
        )
        .orderBy(col("category_revenue").desc())
    )

    print("\nSTEP 6: CATEGORY-WISE SALES")
    category_sales_df.show(truncate=False)

    # STEP 7: Overall sales summary
    print("\nSTEP 7: OVERALL SALES SUMMARY")

    product_sales_df.agg(
        round(spark_sum("total_sales"), 2).alias("total_revenue"),
        spark_sum("total_quantity_sold").alias("total_units_sold"),
        count("product_id").alias("products_sold")
    ).show()

    spark.stop()


if __name__ == "__main__":
    main()
