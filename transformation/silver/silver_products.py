
from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "products.csv"
)

SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" / "products.csv"
)


def transform_products():
    # Read Bronze data
    df = pd.read_csv(BRONZE_FILE)

    print(f"Bronze records: {len(df)}")

    # Remove completely empty rows
    df = df.dropna(how="all")

    # Remove duplicate product IDs
    df = df.drop_duplicates(
        subset=["product_id"]
    )

    # Clean text columns
    text_columns = [
        "product_name",
        "category",
        "brand",
    ]

    for column in text_columns:
        df[column] = (
            df[column]
            .astype(str)
            .str.strip()
        )

    # Convert numeric columns
    df["price"] = pd.to_numeric(
        df["price"],
        errors="coerce"
    )

    df["stock_quantity"] = pd.to_numeric(
        df["stock_quantity"],
        errors="coerce"
    )

    # Remove invalid critical records
    df = df.dropna(
        subset=[
            "product_id",
            "product_name",
            "category",
            "price",
        ]
    )

    # Price cannot be negative
    df = df[df["price"] >= 0]

    # Stock cannot be negative
    df["stock_quantity"] = (
        df["stock_quantity"]
        .fillna(0)
        .clip(lower=0)
    )

    # Save Silver data
    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    df.to_csv(
        SILVER_FILE,
        index=False
    )

    print(f"Silver records: {len(df)}")
    print(f"Saved to: {SILVER_FILE}")


if __name__ == "__main__":
    transform_products()
