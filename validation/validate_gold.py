import pandas as pd
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

GOLD_DIR = (
    PROJECT_ROOT
    / "data"
    / "gold"
)


GOLD_CONTRACT = {
    "fact_orders": {
        "required_columns": [
            "order_id",
            "customer_id",
            "customer_name",
            "email",
            "order_date",
            "order_status",
            "payment_method",
            "total_amount"
        ],
        "unique_columns": [
            "order_id"
        ],
        "non_negative_columns": [
            "total_amount"
        ]
    },

    "fact_order_items": {
        "required_columns": [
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
        ],
        "unique_columns": [
            "order_item_id"
        ],
        "positive_columns": [
            "quantity"
        ],
        "non_negative_columns": [
            "unit_price",
            "line_amount"
        ]
    },

    "dim_customers": {
        "required_columns": [
            "customer_id",
            "customer_name",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        ],
        "unique_columns": [
            "customer_id"
        ]
    },

    "dim_products": {
        "required_columns": [
            "product_id",
            "product_name",
            "category",
            "brand",
            "price",
            "stock_quantity"
        ],
        "unique_columns": [
            "product_id"
        ],
        "non_negative_columns": [
            "price",
            "stock_quantity"
        ]
    },

    "dim_date": {
        "required_columns": [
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
        ],
        "unique_columns": [
            "date_key",
            "date"
        ]
    }
}


def validate_gold_dataset(
    dataset_name,
    rules
):

    file_path = (
        GOLD_DIR
        / f"{dataset_name}.csv"
    )

    if not file_path.exists():

        print(
            f"\n{dataset_name} validation FAILED"
        )

        print(
            f"❌ File not found: {file_path}"
        )

        return False

    df = pd.read_csv(
        file_path
    )

    errors = []

    # Required columns
    for column in rules.get(
        "required_columns",
        []
    ):

        if column not in df.columns:

            errors.append(
                f"Missing required column: "
                f"{column}"
            )

    # Duplicate rows
    duplicate_rows = (
        df.duplicated().sum()
    )

    if duplicate_rows > 0:

        errors.append(
            f"Found {duplicate_rows} "
            f"duplicate rows"
        )

    # Unique columns
    for column in rules.get(
        "unique_columns",
        []
    ):

        if column not in df.columns:
            continue

        duplicate_count = (
            df[column]
            .duplicated()
            .sum()
        )

        if duplicate_count > 0:

            errors.append(
                f"{column} contains "
                f"{duplicate_count} duplicates"
            )

    # Non-negative columns
    for column in rules.get(
        "non_negative_columns",
        []
    ):

        if column not in df.columns:
            continue

        values = pd.to_numeric(
            df[column],
            errors="coerce"
        )

        invalid_count = (
            values.lt(0)
            .sum()
        )

        if invalid_count > 0:

            errors.append(
                f"{column} contains "
                f"{invalid_count} "
                f"negative values"
            )

    # Positive columns
    for column in rules.get(
        "positive_columns",
        []
    ):

        if column not in df.columns:
            continue

        values = pd.to_numeric(
            df[column],
            errors="coerce"
        )

        invalid_count = (
            values.le(0)
            .sum()
        )

        if invalid_count > 0:

            errors.append(
                f"{column} contains "
                f"{invalid_count} "
                f"values <= 0"
            )

    if errors:

        print(
            f"\n{dataset_name} "
            f"validation FAILED"
        )

        for error in errors:

            print(
                f"❌ {error}"
            )

        return False

    print(
        f"{dataset_name} "
        f"validation PASSED"
    )

    return True


def validate_all():

    overall_success = True

    for dataset_name, rules in (
        GOLD_CONTRACT.items()
    ):

        success = validate_gold_dataset(
            dataset_name,
            rules
        )

        if not success:
            overall_success = False

    print()

    if overall_success:

        print(
            "Gold layer validation PASSED"
        )

    else:

        print(
            "Gold layer validation FAILED"
        )

    return overall_success


if __name__ == "__main__":

    success = validate_all()

    if not success:
        raise SystemExit(1)