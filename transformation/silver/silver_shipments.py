from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "bronze" / "shipments.csv"
)
SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" / "shipments.csv"
)


def transform_shipments():
    df = pd.read_csv(BRONZE_FILE)
    print(f"Bronze records: {len(df)}")

    # Remove empty rows and duplicate shipment IDs
    df = df.dropna(how="all")
    df = df.drop_duplicates(subset=["shipment_id"])

    # Clean text fields
    text_columns = ["carrier", "shipment_status"]

    for column in text_columns:
        df[column] = df[column].astype("string").str.strip()

    df["shipment_status"] = df["shipment_status"].str.title()

    # Convert shipment and delivery dates
    df["shipment_date"] = pd.to_datetime(
        df["shipment_date"],
        errors="coerce"
    )

    df["delivery_date"] = pd.to_datetime(
        df["delivery_date"],
        errors="coerce"
    )

    # Remove records missing essential fields
    df = df.dropna(
        subset=[
            "shipment_id",
            "order_id",
            "carrier",
            "shipment_date",
            "shipment_status",
        ]
    ).copy()

    # A delivery date cannot be earlier than shipment date
    invalid_delivery = (
        df["delivery_date"].notna()
        & (df["delivery_date"] < df["shipment_date"])
    )
    df = df[~invalid_delivery].copy()

    # Save Silver data
    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )
    df.to_csv(SILVER_FILE, index=False)

    print(f"Silver records: {len(df)}")
    print(f"Saved to: {SILVER_FILE}")


if __name__ == "__main__":
    transform_shipments()