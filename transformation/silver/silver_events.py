import pandas as pd
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_FILE = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "events.csv"
)

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
)

SILVER_FILE = (
    SILVER_DIR
    / "events.csv"
)


def normalize_id(series):
    numeric = pd.to_numeric(
        series,
        errors="coerce"
    )

    return (
        numeric
        .astype("Int64")
        .astype("string")
    )


def transform_events():

    df = pd.read_csv(BRONZE_FILE)

    # Remove completely empty rows
    df = df.dropna(how="all")

    # Remove duplicate events
    if "event_id" in df.columns:
        df = df.drop_duplicates(
            subset=["event_id"]
        )

    # Normalize text columns
    text_columns = [
        "event_type",
        "search_term"
    ]

    for column in text_columns:
        if column in df.columns:
            df[column] = (
                df[column]
                .astype("string")
                .str.strip()
            )

    # Normalize IDs consistently
    if "event_id" in df.columns:
        df["event_id"] = (
            df["event_id"]
            .astype("string")
            .str.strip()
        )

    if "customer_id" in df.columns:
        df["customer_id"] = normalize_id(
            df["customer_id"]
        )

    if "product_id" in df.columns:
        df["product_id"] = normalize_id(
            df["product_id"]
        )

    # Standardize event type
    if "event_type" in df.columns:
        df["event_type"] = (
            df["event_type"]
            .str.lower()
        )

    # Parse timestamp
    if "event_timestamp" in df.columns:
        df["event_timestamp"] = pd.to_datetime(
            df["event_timestamp"],
            errors="coerce"
        )

    # Convert empty strings to missing values
    for column in df.columns:
        if df[column].dtype == "string":
            df[column] = df[column].replace(
                "",
                pd.NA
            )

    # Remove rows missing critical fields
    required_columns = [
        "event_id",
        "event_timestamp",
        "event_type"
    ]

    df = df.dropna(
        subset=required_columns
    )

    # Keep only supported event types
    allowed_event_types = [
        "product_view",
        "search",
        "add_to_cart",
        "remove_from_cart",
        "purchase"
    ]

    df = df[
        df["event_type"].isin(
            allowed_event_types
        )
    ]

    # Search events are allowed to have no product_id.
    # Other event types should have a product_id.
    non_search_events = (
        df["event_type"] != "search"
    )

    df.loc[
        non_search_events
        & df["product_id"].isna(),
        "product_id"
    ] = pd.NA

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    df.to_csv(
        SILVER_FILE,
        index=False
    )

    print(
        f"Silver events created: {SILVER_FILE}"
    )

    print(
        f"Rows written: {len(df)}"
    )


if __name__ == "__main__":
    transform_events()