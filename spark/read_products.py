
from pathlib import Path
from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parent.parent
PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommerceReadProducts")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 60)
    print("READING E-COMMERCE PRODUCTS USING PYSPARK")
    print("=" * 60)

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    print("\nPRODUCT DATA")
    df.show(10, truncate=False)

    print("\nDATAFRAME SCHEMA")
    df.printSchema()

    print("\nTOTAL PRODUCT RECORDS")
    print(df.count())

    print("\nCOLUMN NAMES")
    print(df.columns)

    spark.stop()


if __name__ == "__main__":
    main()
