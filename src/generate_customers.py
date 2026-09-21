import csv
import random
from datetime import date, timedelta
from pathlib import Path


# Number of customers to generate
NUM_CUSTOMERS = 1000

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Output location
OUTPUT_FILE = PROJECT_ROOT / "data" / "customers.csv"


first_names = [
    "Aarav", "Ananya", "Arjun", "Diya", "Ishaan",
    "Kavya", "Meera", "Rohan", "Sneha", "Vihaan",
    "Aditi", "Rahul", "Neha", "Karan", "Pooja"
]

last_names = [
    "Sharma", "Basu", "Das", "Roy", "Gupta",
    "Patel", "Singh", "Verma", "Nair", "Mehta"
]

cities = [
    "Kolkata",
    "Bengaluru",
    "Mumbai",
    "Delhi",
    "Hyderabad",
    "Chennai",
    "Pune",
    "Ahmedabad"
]

states = {
    "Kolkata": "West Bengal",
    "Bengaluru": "Karnataka",
    "Mumbai": "Maharashtra",
    "Delhi": "Delhi",
    "Hyderabad": "Telangana",
    "Chennai": "Tamil Nadu",
    "Pune": "Maharashtra",
    "Ahmedabad": "Gujarat"
}


def random_date(start_date, end_date):
    days_between = (end_date - start_date).days
    random_days = random.randint(0, days_between)

    return start_date + timedelta(days=random_days)


def generate_customers():
    customers = []

    start_date = date(2023, 1, 1)
    end_date = date(2025, 12, 31)

    for customer_id in range(1, NUM_CUSTOMERS + 1):

        first_name = random.choice(first_names)
        last_name = random.choice(last_names)
        city = random.choice(cities)

        customer = {
            "customer_id": customer_id,
            "first_name": first_name,
            "last_name": last_name,
            "email": f"{first_name.lower()}.{last_name.lower()}{customer_id}@example.com",
            "city": city,
            "state": states[city],
            "signup_date": random_date(start_date, end_date)
        }

        customers.append(customer)

    return customers


def save_to_csv(customers):

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as file:

        fieldnames = [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date"
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(customers)


if __name__ == "__main__":

    customers = generate_customers()

    save_to_csv(customers)

    print(f"Generated {len(customers)} customers.")
    print(f"File saved to: {OUTPUT_FILE}")