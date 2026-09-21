import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_FILE = PROJECT_ROOT / "data" / "orders.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "returns.csv"


RETURN_REASONS = [
    "Damaged Product",
    "Wrong Product",
    "Product Not as Expected",
    "Quality Issue",
    "Changed Mind",
    "Late Delivery"
]


RETURN_TYPES = [
    "Return",
    "Cancellation"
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
                "order_status": row["order_status"],
                "total_amount": float(row["total_amount"])
            })

    return orders


def generate_returns(orders):

    returns = []

    return_id = 1

    for order in orders:

        # Only a small percentage of orders
        # will have a return or cancellation.
        if random.random() > 0.12:
            continue

        order_date = datetime.strptime(
            order["order_date"],
            "%Y-%m-%d"
        )

        return_type = random.choice(
            RETURN_TYPES
        )

        if return_type == "Cancellation":

            return_date = order_date + timedelta(
                days=random.randint(0, 2)
            )

        else:

            return_date = order_date + timedelta(
                days=random.randint(5, 30)
            )

        return_record = {
            "return_id": return_id,
            "order_id": order["order_id"],
            "return_type": return_type,
            "return_date": return_date.date(),
            "reason": random.choice(
                RETURN_REASONS
            ),
            "refund_amount": round(
                order["total_amount"],
                2
            )
        }

        returns.append(return_record)

        return_id += 1

    return returns


def save_to_csv(returns):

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
            "return_id",
            "order_id",
            "return_type",
            "return_date",
            "reason",
            "refund_amount"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(returns)


if __name__ == "__main__":

    orders = load_orders()

    print(
        f"Loaded {len(orders)} orders."
    )

    returns = generate_returns(
        orders
    )

    save_to_csv(returns)

    print(
        f"Generated {len(returns)} return/cancellation records."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )