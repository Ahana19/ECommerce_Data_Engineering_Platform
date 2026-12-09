
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    round,
    row_number,
    rank,
    dense_rank
)
from pyspark.sql.window import Window


PROJECT_ROOT = Path(__file__).resolve().parent.parent

PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"
ORDER_ITEMS_FILE = PROJECT_ROOT / "data" / "silver" / "order_items.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommerceProductSalesRanking")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 70)
    print("PYSPARK WINDOW FUNCTIONS - PRODUCT SALES RANKING")
    print("=" * 70)

    # STEP 1: Read datasets
    products_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    order_items_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(ORDER_ITEMS_FILE))
    )

    # STEP 2: Join datasets
    joined_df = order_items_df.join(
        products_df,
        on="product_id",
        how="inner"
    )

    # STEP 3: Calculate product-wise sales
    product_sales_df = (
        joined_df
        .groupBy("product_id", "product_name", "category")
        .agg(
            round(
                spark_sum(
                    col("quantity") * col("unit_price")
                ), 2
            ).alias("total_sales")
        )
    )

    print("\nSTEP 1: PRODUCT SALES DATA")
    product_sales_df.show(5, truncate=False)

    # STEP 4: Define a window for each category
    category_window = (
        Window
        .partitionBy("category")
        .orderBy(col("total_sales").desc())
    )

    # STEP 5: Apply row_number, rank and dense_rank
    ranking_df = (
        product_sales_df
        .withColumn(
            "row_number",
            row_number().over(category_window)
        )
        .withColumn(
            "rank",
            rank().over(category_window)
        )
        .withColumn(
            "dense_rank",
            dense_rank().over(category_window)
        )
    )

    print("\nSTEP 2: PRODUCT RANKING WITHIN EACH CATEGORY")
    ranking_df.orderBy(
        "category",
        "row_number"
    ).show(20, truncate=False)

    # STEP 6: Find top 3 products in every category
    top_three_df = ranking_df.filter(
        col("row_number") <= 3
    )

    print("\nSTEP 3: TOP 3 PRODUCTS IN EACH CATEGORY")
    top_three_df.orderBy(
        "category",
        "row_number"
    ).show(20, truncate=False)

    # STEP 7: Find the overall top 10 products
    overall_window = Window.orderBy(
        col("total_sales").desc()
    )

    overall_top_df = (
        product_sales_df
        .withColumn(
            "overall_rank",
            dense_rank().over(overall_window)
        )
        .filter(col("overall_rank") <= 10)
        .orderBy("overall_rank")
    )

    print("\nSTEP 4: OVERALL TOP 10 PRODUCTS")
    overall_top_df.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
