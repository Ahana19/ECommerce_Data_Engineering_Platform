import pandas as pd
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
)

GOLD_DIR = (
    PROJECT_ROOT
    / "data"
    / "gold"
)

PRODUCTS_FILE = (
    SILVER_DIR
    / "products.csv"
)

OUTPUT_FILE = (
    GOLD_DIR
    / "dim_products.csv"
)


def create_dim_products():

    products = pd.read_csv(
        PRODUCTS_FILE
    )

    dim_products = products[
        [
            "product_id",
            "product_name",
            "category",
            "brand",
            "price",
            "stock_quantity"
        ]
    ].copy()

    # Ensure one record per product.
    dim_products = (
        dim_products
        .drop_duplicates(
            subset=["product_id"]
        )
        .reset_index(drop=True)
    )

    GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    dim_products.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print(
        f"Gold dim_products created: "
        f"{OUTPUT_FILE}"
    )

    print(
        f"Rows written: "
        f"{len(dim_products)}"
    )

    print(
        f"Columns: "
        f"{dim_products.columns.tolist()}"
    )


if __name__ == "__main__":
    create_dim_products()