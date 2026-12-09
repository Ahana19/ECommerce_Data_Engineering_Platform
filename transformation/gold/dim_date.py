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

ORDERS_FILE = (
    SILVER_DIR
    / "orders.csv"
)

OUTPUT_FILE = (
    GOLD_DIR
    / "dim_date.csv"
)


def create_dim_date():

    orders = pd.read_csv(
        ORDERS_FILE
    )

    orders["order_date"] = pd.to_datetime(
        orders["order_date"],
        errors="coerce"
    )

    min_date = orders["order_date"].min()
    max_date = orders["order_date"].max()

    if pd.isna(min_date) or pd.isna(max_date):
        raise ValueError(
            "No valid order dates found."
        )

    date_range = pd.date_range(
        start=min_date.normalize(),
        end=max_date.normalize(),
        freq="D"
    )

    dim_date = pd.DataFrame(
        {
            "date": date_range
        }
    )

    dim_date["date_key"] = (
        dim_date["date"]
        .dt.strftime("%Y%m%d")
        .astype(int)
    )

    dim_date["year"] = (
        dim_date["date"].dt.year
    )

    dim_date["quarter"] = (
        dim_date["date"]
        .dt.quarter
    )

    dim_date["month"] = (
        dim_date["date"].dt.month
    )

    dim_date["month_name"] = (
        dim_date["date"]
        .dt.month_name()
    )

    dim_date["week"] = (
        dim_date["date"]
        .dt.isocalendar()
        .week
        .astype(int)
    )

    dim_date["day"] = (
        dim_date["date"].dt.day
    )

    dim_date["day_name"] = (
        dim_date["date"]
        .dt.day_name()
    )

    dim_date["is_weekend"] = (
        dim_date["date"]
        .dt.dayofweek >= 5
    )

    dim_date = dim_date[
        [
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "week",
            "day",
            "day_name",
            "is_weekend"
        ]
    ]

    GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    dim_date.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print(
        f"Gold dim_date created: "
        f"{OUTPUT_FILE}"
    )

    print(
        f"Rows written: "
        f"{len(dim_date)}"
    )

    print(
        f"Date range: "
        f"{min_date.date()} to "
        f"{max_date.date()}"
    )

    print(
        f"Columns: "
        f"{dim_date.columns.tolist()}"
    )


if __name__ == "__main__":
    create_dim_date()