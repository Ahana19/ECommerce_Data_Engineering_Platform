
import pandas as pd
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_FILE = PROJECT_ROOT / "data" / "bronze" / "customers.csv"
SILVER_FILE = PROJECT_ROOT / "data" / "silver" / "customers.csv"


def transform_customers():

    if not BRONZE_FILE.exists():
        raise FileNotFoundError(
            f"Bronze customers file not found: {BRONZE_FILE}"
        )

    df = pd.read_csv(BRONZE_FILE)

    initial_rows = len(df)

    df["customer_id"] = df["customer_id"].astype("string").str.strip()

    df = df.drop_duplicates(
        subset=["customer_id"],
        keep="first"
    )

    for column in ["first_name", "last_name", "city", "state"]:
        df[column] = df[column].astype("string").str.strip()

    df["email"] = (
        df["email"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    df["signup_date"] = pd.to_datetime(
        df["signup_date"],
        errors="coerce"
    )

    df = df.dropna(
        subset=["customer_id", "email", "signup_date"]
    )

    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    df.to_csv(SILVER_FILE, index=False)

    print("Silver customers created:", SILVER_FILE)
    print("Original rows:", initial_rows)
    print("Cleaned rows:", len(df))
    print("Rows removed:", initial_rows - len(df))


if __name__ == "__main__":
    transform_customers()
