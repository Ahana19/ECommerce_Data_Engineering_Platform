from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "payments.csv"
)
SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" / "payments.csv"
)


def transform_payments():
    df = pd.read_csv(BRONZE_FILE)
    print(f"Bronze records: {len(df)}")

    # Remove empty rows and duplicate payment IDs
    df = df.dropna(how="all")
    df = df.drop_duplicates(subset=["payment_id"])

    # Clean text fields
    text_columns = [
        "payment_method",
        "payment_status",
        "transaction_id",
    ]

    for column in text_columns:
        df[column] = df[column].astype("string").str.strip()

    df["payment_method"] = df["payment_method"].str.title()
    df["payment_status"] = df["payment_status"].str.title()

    # Convert date and amount
    df["payment_date"] = pd.to_datetime(
        df["payment_date"],
        errors="coerce"
    )

    df["amount"] = pd.to_numeric(
        df["amount"],
        errors="coerce"
    )

    # Remove records missing essential fields
    df = df.dropna(
        subset=[
            "payment_id",
            "order_id",
            "payment_date",
            "payment_method",
            "payment_status",
            "amount",
        ]
    )

    # Payment amounts cannot be negative
    df = df[df["amount"] >= 0].copy()

    # Save Silver data
    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )
    df.to_csv(SILVER_FILE, index=False)

    print(f"Silver records: {len(df)}")
    print(f"Saved to: {SILVER_FILE}")


if __name__ == "__main__":
    transform_payments()