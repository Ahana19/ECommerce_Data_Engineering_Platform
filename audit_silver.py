
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

print("\nBRONZE vs SILVER ROW COUNT AUDIT")
print("=" * 65)

for bronze_file in sorted(BRONZE_DIR.glob("*.csv")):

    dataset = bronze_file.stem
    silver_file = SILVER_DIR / bronze_file.name

    bronze_count = len(pd.read_csv(bronze_file))

    if not silver_file.exists():
        print(f"{dataset:15} Bronze: {bronze_count:7} | Silver: MISSING")
        continue

    silver_count = len(pd.read_csv(silver_file))

    difference = bronze_count - silver_count

    print(
        f"{dataset:15} "
        f"Bronze: {bronze_count:7} | "
        f"Silver: {silver_count:7} | "
        f"Difference: {difference:5}"
    )

print("=" * 65)
print("AUDIT COMPLETED")
