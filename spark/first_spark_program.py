
from pyspark.sql import SparkSession


def main():

    # Create Spark session
    spark = (
        SparkSession.builder
        .appName("ECommerceFirstSparkProgram")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 50)
    print("FIRST PYSPARK PROGRAM")
    print("=" * 50)

    print(f"Spark Version: {spark.version}")
    print(f"Execution Mode: {spark.sparkContext.master}")

    # Sample e-commerce data
    data = [
        (1, "Laptop", 55000),
        (2, "Mobile", 25000),
        (3, "Headphones", 3000),
        (4, "Keyboard", 1500),
        (5, "Monitor", 12000)
    ]

    columns = ["product_id", "product_name", "price"]

    # Create Spark DataFrame
    df = spark.createDataFrame(data, columns)

    print("\nPRODUCT DATAFRAME")
    df.show()

    print("\nDATAFRAME SCHEMA")
    df.printSchema()

    print("\nTOTAL PRODUCTS")
    print(df.count())

    spark.stop()


if __name__ == "__main__":
    main()
