from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = PROJECT_ROOT / "data" / "bronze" / "orders.csv"
SILVER_FILE = PROJECT_ROOT / "data" / "silver" / "orders.csv"


def transform_orders():
    df = pd.read_csv(BRONZE_FILE)

    print(f"Bronze records: {len(df)}")

    # Remove completely empty rows
    df = df.dropna(how="all")

    # Remove duplicate orders
    df = df.drop_duplicates(subset=["order_id"])

    # Clean text fields
    text_columns = [
        "order_status",
        "payment_method",
    ]

    for column in text_columns:
        df[column] = (
            df[column]
            .astype(str)
            .str.strip()
        )

    # Standardize status and payment method
    df["order_status"] = df["order_status"].str.title()
    df["payment_method"] = df["payment_method"].str.title()

    # Convert data types
    df["order_date"] = pd.to_datetime(
        df["order_date"],
        errors="coerce"
    )

    df["total_amount"] = pd.to_numeric(
        df["total_amount"],
        errors="coerce"
    )

    # Remove records with invalid critical fields
    df = df.dropna(
        subset=[
            "order_id",
            "customer_id",
            "order_date",
            "total_amount",
        ]
    )

    # Business rule: order amount cannot be negative
    df = df[df["total_amount"] >= 0]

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
    transform_orders()