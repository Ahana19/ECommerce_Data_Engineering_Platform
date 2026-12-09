from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "order_items.csv"
)
SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" / "order_items.csv"
)


def transform_order_items():
    df = pd.read_csv(BRONZE_FILE)
    print(f"Bronze records: {len(df)}")

    # Remove completely empty rows and duplicate item IDs
    df = df.dropna(how="all")
    df = df.drop_duplicates(subset=["order_item_id"])

    # Convert numeric fields
    numeric_columns = [
        "quantity",
        "unit_price",
        "total_price",
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    # Remove rows missing required values
    df = df.dropna(
        subset=[
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_price",
        ]
    )

    # Keep only valid quantities and non-negative prices
    df = df[
        (df["quantity"] > 0)
        & (df["unit_price"] >= 0)
        & (df["total_price"] >= 0)
    ].copy()

    # Standardize numeric types
    df["quantity"] = df["quantity"].astype(int)

    # Save Silver data
    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )
    df.to_csv(SILVER_FILE, index=False)

    print(f"Silver records: {len(df)}")
    print(f"Saved to: {SILVER_FILE}")


if __name__ == "__main__":
    transform_order_items()