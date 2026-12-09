from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "returns.csv"
)
SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" / "returns.csv"
)


def transform_returns():
    df = pd.read_csv(BRONZE_FILE)
    print(f"Bronze records: {len(df)}")

    # Remove completely empty rows and duplicate return IDs
    df = df.dropna(how="all")
    df = df.drop_duplicates(subset=["return_id"])

    # Clean text fields
    text_columns = ["return_type", "reason"]

    for column in text_columns:
        df[column] = df[column].astype("string").str.strip()

    df["return_type"] = df["return_type"].str.title()

    # Convert date and refund amount
    df["return_date"] = pd.to_datetime(
        df["return_date"],
        errors="coerce"
    )

    df["refund_amount"] = pd.to_numeric(
        df["refund_amount"],
        errors="coerce"
    )

    # Remove records missing required fields
    df = df.dropna(
        subset=[
            "return_id",
            "order_id",
            "return_type",
            "return_date",
            "refund_amount",
        ]
    ).copy()

    # Keep only recognized return types and non-negative refunds
    df = df[
        df["return_type"].isin(["Return", "Cancellation"])
        & (df["refund_amount"] >= 0)
    ].copy()

    # Save Silver data
    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )
    df.to_csv(SILVER_FILE, index=False)

    print(f"Silver records: {len(df)}")
    print(f"Saved to: {SILVER_FILE}")


if __name__ == "__main__":
    transform_returns()