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

ORDER_ITEMS_FILE = (
    SILVER_DIR
    / "order_items.csv"
)

ORDERS_FILE = (
    SILVER_DIR
    / "orders.csv"
)

PRODUCTS_FILE = (
    SILVER_DIR
    / "products.csv"
)

OUTPUT_FILE = (
    GOLD_DIR
    / "fact_order_items.csv"
)


def create_fact_order_items():

    order_items = pd.read_csv(
        ORDER_ITEMS_FILE
    )

    orders = pd.read_csv(
        ORDERS_FILE
    )

    products = pd.read_csv(
        PRODUCTS_FILE
    )

    # Select only the order attributes
    # required for analytics.
    orders = orders[
        [
            "order_id",
            "customer_id",
            "order_date",
            "order_status",
            "payment_method"
        ]
    ]

    # Select only the product attributes
    # required for analytics.
    products = products[
        [
            "product_id",
            "product_name",
            "category",
            "brand"
        ]
    ]

    # Join order items with orders.
    fact_order_items = order_items.merge(
        orders,
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    # Join the result with products.
    fact_order_items = fact_order_items.merge(
        products,
        on="product_id",
        how="left",
        validate="many_to_one"
    )

    # Calculate line-level revenue.
    fact_order_items["line_amount"] = (
        fact_order_items["quantity"]
        * fact_order_items["unit_price"]
    )

    # Arrange columns for analytics.
    fact_order_items = fact_order_items[
        [
            "order_item_id",
            "order_id",
            "customer_id",
            "product_id",
            "product_name",
            "category",
            "brand",
            "quantity",
            "unit_price",
            "line_amount",
            "order_date",
            "order_status",
            "payment_method"
        ]
    ]

    GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    fact_order_items.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print(
        f"Gold fact_order_items created: "
        f"{OUTPUT_FILE}"
    )

    print(
        f"Rows written: "
        f"{len(fact_order_items)}"
    )

    print(
        f"Columns: "
        f"{fact_order_items.columns.tolist()}"
    )


if __name__ == "__main__":
    create_fact_order_items()
    