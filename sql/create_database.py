import duckdb
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

GOLD_DIR = (
    PROJECT_ROOT
    / "data"
    / "gold"
)

DATABASE_DIR = (
    PROJECT_ROOT
    / "data"
    / "warehouse"
)

DATABASE_FILE = (
    DATABASE_DIR
    / "ecommerce.duckdb"
)


def create_database():

    DATABASE_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    connection = duckdb.connect(
        str(DATABASE_FILE)
    )

    tables = {
        "fact_orders": "fact_orders.csv",
        "fact_order_items": "fact_order_items.csv",
        "dim_customers": "dim_customers.csv",
        "dim_products": "dim_products.csv",
        "dim_date": "dim_date.csv"
    }

    for table_name, file_name in tables.items():

        file_path = (
            GOLD_DIR / file_name
        )

        connection.execute(
            f"""
            CREATE OR REPLACE TABLE {table_name} AS
            SELECT *
            FROM read_csv_auto(?)
            """,
            [str(file_path)]
        )

        row_count = connection.execute(
            f"""
            SELECT COUNT(*)
            FROM {table_name}
            """
        ).fetchone()[0]

        print(
            f"{table_name}: "
            f"{row_count} rows"
        )

    connection.close()

    print()
    print(
        f"DuckDB database created: "
        f"{DATABASE_FILE}"
    )


if __name__ == "__main__":
    create_database()