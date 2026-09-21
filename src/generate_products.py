import csv
import random
from pathlib import Path


NUM_PRODUCTS = 200

PROJECT_ROOT = Path(__file__).resolve().parent.parent

OUTPUT_FILE = PROJECT_ROOT / "data" / "products.csv"


categories = {
    "Electronics": [
        "Laptop",
        "Smartphone",
        "Headphones",
        "Smartwatch",
        "Tablet"
    ],
    "Fashion": [
        "T-Shirt",
        "Jeans",
        "Shoes",
        "Jacket",
        "Dress"
    ],
    "Home": [
        "Chair",
        "Table",
        "Lamp",
        "Bedsheet",
        "Curtains"
    ],
    "Beauty": [
        "Face Cream",
        "Shampoo",
        "Perfume",
        "Lipstick",
        "Face Wash"
    ],
    "Sports": [
        "Running Shoes",
        "Cricket Bat",
        "Football",
        "Yoga Mat",
        "Dumbbells"
    ]
}


brands = [
    "Nova",
    "Prime",
    "Urban",
    "Zenith",
    "Apex",
    "Vertex",
    "Elite",
    "ProMax"
]


def generate_products():

    products = []

    product_id = 1

    for category, product_types in categories.items():

        for product_type in product_types:

            for _ in range(8):

                brand = random.choice(brands)

                product = {
                    "product_id": product_id,
                    "product_name": f"{brand} {product_type}",
                    "category": category,
                    "brand": brand,
                    "price": round(random.uniform(10, 2000), 2),
                    "stock_quantity": random.randint(0, 500)
                }

                products.append(product)

                product_id += 1

    return products


def save_to_csv(products):

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        fieldnames = [
            "product_id",
            "product_name",
            "category",
            "brand",
            "price",
            "stock_quantity"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(products)


if __name__ == "__main__":

    products = generate_products()

    save_to_csv(products)

    print(f"Generated {len(products)} products.")
    print(f"File saved to: {OUTPUT_FILE}")