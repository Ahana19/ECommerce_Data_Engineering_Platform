import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_FILE = PROJECT_ROOT / "data" / "orders.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "payments.csv"


PAYMENT_STATUSES = [
    "Success",
    "Success",
    "Success",
    "Success",
    "Failed",
    "Pending",
    "Refunded"
]


def load_orders():

    orders = []

    with open(
        ORDERS_FILE,
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            orders.append({
                "order_id": int(row["order_id"]),
                "order_date": row["order_date"],
                "total_amount": float(row["total_amount"])
            })

    return orders


def generate_payments(orders):

    payments = []

    for payment_id, order in enumerate(
        orders,
        start=1
    ):

        order_date = datetime.strptime(
            order["order_date"],
            "%Y-%m-%d"
        )

        payment_date = order_date + timedelta(
            days=random.randint(0, 2)
        )

        payment_status = random.choice(
            PAYMENT_STATUSES
        )

        payment = {
            "payment_id": payment_id,
            "order_id": order["order_id"],
            "payment_date": payment_date.date(),
            "payment_method": random.choice([
                "Credit Card",
                "Debit Card",
                "UPI",
                "Net Banking",
                "Cash on Delivery"
            ]),
            "payment_status": payment_status,
            "amount": order["total_amount"],
            "transaction_id": f"TXN{payment_id:08d}"
        }

        payments.append(payment)

    return payments


def save_to_csv(payments):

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
            "payment_id",
            "order_id",
            "payment_date",
            "payment_method",
            "payment_status",
            "amount",
            "transaction_id"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(payments)


if __name__ == "__main__":

    orders = load_orders()

    print(
        f"Loaded {len(orders)} orders."
    )

    payments = generate_payments(orders)

    save_to_csv(payments)

    print(
        f"Generated {len(payments)} payments."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )