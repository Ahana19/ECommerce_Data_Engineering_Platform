import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_FILE = PROJECT_ROOT / "data" / "orders.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "shipments.csv"


SHIPPING_CARRIERS = [
    "Delhivery",
    "Blue Dart",
    "DTDC",
    "Ecom Express",
    "XpressBees"
]


SHIPMENT_STATUSES = [
    "Delivered",
    "Delivered",
    "Delivered",
    "Shipped",
    "In Transit",
    "Out for Delivery",
    "Returned"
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
                "order_status": row["order_status"]
            })

    return orders


def generate_shipments(orders):

    shipments = []

    shipment_id = 1

    for order in orders:

        order_date = datetime.strptime(
            order["order_date"],
            "%Y-%m-%d"
        )

        shipment_date = order_date + timedelta(
            days=random.randint(1, 3)
        )

        delivery_date = shipment_date + timedelta(
            days=random.randint(2, 7)
        )

        shipment_status = random.choice(
            SHIPMENT_STATUSES
        )

        shipment = {
            "shipment_id": shipment_id,
            "order_id": order["order_id"],
            "carrier": random.choice(
                SHIPPING_CARRIERS
            ),
            "shipment_date": shipment_date.date(),
            "delivery_date": delivery_date.date(),
            "shipment_status": shipment_status
        }

        shipments.append(shipment)

        shipment_id += 1

    return shipments


def save_to_csv(shipments):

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
            "shipment_id",
            "order_id",
            "carrier",
            "shipment_date",
            "delivery_date",
            "shipment_status"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(shipments)


if __name__ == "__main__":

    orders = load_orders()

    print(
        f"Loaded {len(orders)} orders."
    )

    shipments = generate_shipments(
        orders
    )

    save_to_csv(shipments)

    print(
        f"Generated {len(shipments)} shipments."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )