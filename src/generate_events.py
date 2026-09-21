import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

CUSTOMERS_FILE = PROJECT_ROOT / "data" / "customers.csv"
PRODUCTS_FILE = PROJECT_ROOT / "data" / "products.csv"

OUTPUT_FILE = PROJECT_ROOT / "data" / "events.csv"


EVENT_TYPES = [
    "product_view",
    "product_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "purchase"
]


SEARCH_TERMS = [
    "laptop",
    "smartphone",
    "shoes",
    "headphones",
    "watch",
    "jeans",
    "tablet",
    "perfume",
    "chair",
    "football"
]


def load_ids(file_path, column_name):

    ids = []

    with open(
        file_path,
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            ids.append(
                int(row[column_name])
            )

    return ids


def generate_events(
    customer_ids,
    product_ids,
    num_events=30000
):

    events = []

    start_date = datetime(
        2025,
        1,
        1
    )

    end_date = datetime(
        2025,
        12,
        31,
        23,
        59,
        59
    )

    total_seconds = int(
        (end_date - start_date).total_seconds()
    )

    for event_id in range(
        1,
        num_events + 1
    ):

        random_seconds = random.randint(
            0,
            total_seconds
        )

        event_timestamp = (
            start_date
            + timedelta(
                seconds=random_seconds
            )
        )

        event_type = random.choice(
            EVENT_TYPES
        )

        customer_id = random.choice(
            customer_ids
        )

        product_id = None
        search_term = None

        if event_type != "search":

            product_id = random.choice(
                product_ids
            )

        else:

            search_term = random.choice(
                SEARCH_TERMS
            )

        event = {
            "event_id": event_id,
            "event_timestamp": event_timestamp,
            "customer_id": customer_id,
            "product_id": product_id,
            "event_type": event_type,
            "search_term": search_term
        }

        events.append(event)

    return events


def save_to_csv(events):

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
            "event_id",
            "event_timestamp",
            "customer_id",
            "product_id",
            "event_type",
            "search_term"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        writer.writerows(events)


if __name__ == "__main__":

    customer_ids = load_ids(
        CUSTOMERS_FILE,
        "customer_id"
    )

    product_ids = load_ids(
        PRODUCTS_FILE,
        "product_id"
    )

    print(
        f"Loaded {len(customer_ids)} customers."
    )

    print(
        f"Loaded {len(product_ids)} products."
    )

    events = generate_events(
        customer_ids,
        product_ids
    )

    save_to_csv(events)

    print(
        f"Generated {len(events)} events."
    )

    print(
        f"File saved to: {OUTPUT_FILE}"
    )