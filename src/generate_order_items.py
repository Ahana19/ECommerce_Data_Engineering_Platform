import csv
import random
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_FILE = PROJECT_ROOT / "data" / "orders.csv"
PRODUCTS_FILE = PROJECT_ROOT / "data" / "products.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "order_items.csv"


def load_ids(file_path, column_name):

    ids = []

    with open(
        file_path,
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:
            ids.append(int(row[column_name]))

    return ids


def generate_order_items(order_ids, product_ids):

    order_items = []

    order_item_id = 1

    for order_id in order_ids:

        number_of_products = random.randint(1, 5)

        selected_products = random.sample(
            product_ids,
            number_of_products
        )

        for product_id in selected_products:

            quantity = random.randint(1, 3)

            unit_price = round(
                random.uniform(10, 2000),
                2
            )

            total_price = round(
                quantity * unit_price,
                2
            )

            order_item = {
                "order_item_id": order_item_id,
                "order_id": order_id,
                "product_id": product_id,
                "quantity": quantity,
                "unit_price": unit_price,
                "total_price": total_price
            }

            order_items.append(order_item)

            order_item_id += 1

    return order_items


def save_to_csv(order_items):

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
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_price"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(order_items)


if __name__ == "__main__":

    order_ids = load_ids(
        ORDERS_FILE,
        "order_id"
    )

    product_ids = load_ids(
        PRODUCTS_FILE,
        "product_id"
    )

    print(
        f"Loaded {len(order_ids)} orders."
    )

    print(
        f"Loaded {len(product_ids)} products."
    )

    order_items = generate_order_items(
        order_ids,
        product_ids
    )

    save_to_csv(order_items)

    print(
        f"Generated {len(order_items)} order items."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )