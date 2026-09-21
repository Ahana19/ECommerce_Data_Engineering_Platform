import csv
import random
from datetime import date, timedelta
from pathlib import Path


NUM_ORDERS = 5000

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CUSTOMERS_FILE = PROJECT_ROOT / "data" / "customers.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "orders.csv"


ORDER_STATUSES = [
    "Delivered",
    "Delivered",
    "Delivered",
    "Delivered",
    "Shipped",
    "Processing",
    "Cancelled",
    "Returned"
]


PAYMENT_METHODS = [
    "Credit Card",
    "Debit Card",
    "UPI",
    "Net Banking",
    "Cash on Delivery"
]


def load_customer_ids():

    customer_ids = []

    with open(
        CUSTOMERS_FILE,
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:
            customer_ids.append(int(row["customer_id"]))

    return customer_ids


def random_date(start_date, end_date):

    days_between = (end_date - start_date).days

    random_days = random.randint(
        0,
        days_between
    )

    return start_date + timedelta(
        days=random_days
    )


def generate_orders(customer_ids):

    orders = []

    start_date = date(2024, 1, 1)
    end_date = date(2025, 12, 31)

    for order_id in range(1, NUM_ORDERS + 1):

        customer_id = random.choice(
            customer_ids
        )

        order_date = random_date(
            start_date,
            end_date
        )

        status = random.choice(
            ORDER_STATUSES
        )

        payment_method = random.choice(
            PAYMENT_METHODS
        )

        total_amount = round(
            random.uniform(20, 5000),
            2
        )

        order = {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": order_date,
            "order_status": status,
            "payment_method": payment_method,
            "total_amount": total_amount
        }

        orders.append(order)

    return orders


def save_to_csv(orders):

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        fieldnames = [
            "order_id",
            "customer_id",
            "order_date",
            "order_status",
            "payment_method",
            "total_amount"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(orders)


if __name__ == "__main__":

    customer_ids = load_customer_ids()

    print(
        f"Loaded {len(customer_ids)} customers."
    )

    orders = generate_orders(
        customer_ids
    )

    save_to_csv(orders)

    print(
        f"Generated {len(orders)} orders."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )