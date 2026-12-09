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

CUSTOMERS_FILE = (
    SILVER_DIR
    / "customers.csv"
)

OUTPUT_FILE = (
    GOLD_DIR
    / "dim_customers.csv"
)


def create_dim_customers():

    customers = pd.read_csv(
        CUSTOMERS_FILE
    )

    dim_customers = customers[
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        ]
    ].copy()

    # Create a business-friendly customer name.
    dim_customers["customer_name"] = (
        dim_customers["first_name"].fillna("")
        + " "
        + dim_customers["last_name"].fillna("")
    ).str.strip()

    # Keep customer_id as the first column.
    dim_customers = dim_customers[
        [
            "customer_id",
            "customer_name",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        ]
    ]

    # Ensure one record per customer.
    dim_customers = (
        dim_customers
        .drop_duplicates(
            subset=["customer_id"]
        )
        .reset_index(drop=True)
    )

    GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    dim_customers.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print(
        f"Gold dim_customers created: "
        f"{OUTPUT_FILE}"
    )

    print(
        f"Rows written: "
        f"{len(dim_customers)}"
    )

    print(
        f"Columns: "
        f"{dim_customers.columns.tolist()}"
    )


if __name__ == "__main__":
    create_dim_customers()