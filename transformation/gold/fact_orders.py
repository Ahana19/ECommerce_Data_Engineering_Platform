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

CUSTOMERS_FILE = (
    SILVER_DIR
    / "customers.csv"
)

OUTPUT_FILE = (
    GOLD_DIR
    / "fact_orders.csv"
)


def create_fact_orders():

    orders = pd.read_csv(
        ORDERS_FILE
    )

    customers = pd.read_csv(
        CUSTOMERS_FILE
    )

    customer_columns = [
        "customer_id",
        "first_name",
        "last_name",
        "email"
    ]

    customers = customers[
        customer_columns
    ]

    customers["customer_name"] = (
        customers["first_name"].fillna("")
        + " "
        + customers["last_name"].fillna("")
    ).str.strip()

    customers = customers[
        [
            "customer_id",
            "customer_name",
            "email"
        ]
    ]

    fact_orders = orders.merge(
        customers,
        on="customer_id",
        how="left",
        validate="many_to_one"
    )

    fact_orders = fact_orders[
        [
            "order_id",
            "customer_id",
            "customer_name",
            "email",
            "order_date",
            "order_status",
            "payment_method",
            "total_amount"
        ]
    ]

    GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    fact_orders.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print(
        f"Gold fact_orders created: "
        f"{OUTPUT_FILE}"
    )

    print(
        f"Rows written: "
        f"{len(fact_orders)}"
    )

    print(
        f"Columns: "
        f"{fact_orders.columns.tolist()}"
    )


if __name__ == "__main__":
    create_fact_orders()