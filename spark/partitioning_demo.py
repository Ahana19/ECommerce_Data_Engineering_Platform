
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


PROJECT_ROOT = Path(__file__).resolve().parent.parent

PRODUCTS_FILE = PROJECT_ROOT / "data" / "silver" / "products.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("ECommercePartitioningDemo")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 70)
    print("PYSPARK PARTITIONING AND PERFORMANCE")
    print("=" * 70)

    # STEP 1: Read products
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(PRODUCTS_FILE))
    )

    print("\nSTEP 1: ORIGINAL DATASET")
    print("Total records:", df.count())
    print("Original partitions:", df.rdd.getNumPartitions())

    # STEP 2: Repartition into 4 partitions
    repartitioned_df = df.repartition(4)

    print("\nSTEP 2: REPARTITIONED DATA")
    print("Number of partitions:", repartitioned_df.rdd.getNumPartitions())
    print("Total records:", repartitioned_df.count())

    # STEP 3: Coalesce into 2 partitions
    coalesced_df = repartitioned_df.coalesce(2)

    print("\nSTEP 3: COALESCED DATA")
    print("Number of partitions:", coalesced_df.rdd.getNumPartitions())
    print("Total records:", coalesced_df.count())

    # STEP 4: Filter products
    filtered_df = repartitioned_df.filter(
        col("price") > 1000
    )

    print("\nSTEP 4: FILTERED DATA")
    print("Products above 1000:", filtered_df.count())
    print("Partitions:", filtered_df.rdd.getNumPartitions())

    # STEP 5: Examine Spark execution plan
    print("\nSTEP 5: SPARK EXECUTION PLAN")
    filtered_df.explain(mode="formatted")

    spark.stop()


if __name__ == "__main__":
    main()
