import json
import sys
from pathlib import Path

import pandas as pd

from data_validator import DataValidator


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SILVER_DIR = PROJECT_ROOT / "data" / "silver"

CONTRACT_FILE = (
    PROJECT_ROOT
    / "validation"
    / "rules"
    / "data_contract.json"
)


def load_contract():
    with open(
        CONTRACT_FILE,
        "r",
        encoding="utf-8"
    ) as file:
        return json.load(file)


def load_silver_dataset(dataset_name):
    file_path = (
        SILVER_DIR / f"{dataset_name}.csv"
    )

    if not file_path.exists():
        raise FileNotFoundError(
            f"Silver dataset not found: {file_path}"
        )

    return pd.read_csv(file_path)


def normalize_reference_values(series):
    """
    Normalize identifiers consistently before
    performing referential integrity checks.
    """

    numeric = pd.to_numeric(
        series,
        errors="coerce"
    )

    numeric_mask = numeric.notna()

    normalized = (
        series
        .astype("string")
        .str.strip()
    )

    normalized.loc[numeric_mask] = (
        numeric.loc[numeric_mask]
        .astype("Int64")
        .astype("string")
    )

    normalized = normalized.replace(
        "",
        pd.NA
    )

    return normalized


def run_validation(dataset_name):

    contract = load_contract()

    if dataset_name not in contract:
        raise ValueError(
            f"No data contract found for dataset: "
            f"{dataset_name}"
        )

    df = load_silver_dataset(
        dataset_name
    )

    rules = contract[dataset_name]

    validator = DataValidator(
        dataframe=df,
        dataset_name=dataset_name
    )

    validator.required_columns(
        rules.get("required_columns", [])
    )

    validator.not_null(
        rules.get("not_null", [])
    )

    validator.unique(
        rules.get("unique", [])
    )

    validator.duplicate_rows()

    validator.data_types(
        rules.get("data_types", {})
    )

    for column, allowed_values in rules.get(
        "allowed_values",
        {}
    ).items():

        validator.allowed_values(
            column,
            allowed_values
        )

    for column, range_rules in rules.get(
        "ranges",
        {}
    ).items():

        validator.range_check(
            column=column,
            minimum=range_rules.get(
                "minimum"
            ),
            maximum=range_rules.get(
                "maximum"
            ),
            exclusive_minimum=range_rules.get(
                "exclusive_minimum",
                False
            ),
            exclusive_maximum=range_rules.get(
                "exclusive_maximum",
                False
            )
        )

    return validator.validate()


def validate_referential_integrity():

    contract = load_contract()

    errors = []

    for dataset_name, rules in contract.items():

        relationships = rules.get(
            "relationships",
            []
        )

        if not relationships:
            continue

        child_df = load_silver_dataset(
            dataset_name
        )

        for relationship in relationships:

            child_column = relationship[
                "column"
            ]

            parent_dataset = relationship[
                "references_dataset"
            ]

            parent_column = relationship[
                "references_column"
            ]

            if child_column not in child_df.columns:

                errors.append(
                    f"{dataset_name}.{child_column} "
                    f"does not exist"
                )

                continue

            parent_df = load_silver_dataset(
                parent_dataset
            )

            if parent_column not in parent_df.columns:

                errors.append(
                    f"{parent_dataset}.{parent_column} "
                    f"does not exist"
                )

                continue

            child_values = (
                normalize_reference_values(
                    child_df[child_column]
                )
                .dropna()
            )

            parent_values = set(
                normalize_reference_values(
                    parent_df[parent_column]
                )
                .dropna()
            )

            orphan_values = (
                child_values[
                    ~child_values.isin(
                        parent_values
                    )
                ]
            )

            orphan_count = (
                orphan_values.shape[0]
            )

            if orphan_count > 0:

                errors.append(
                    f"{dataset_name}.{child_column} "
                    f"contains {orphan_count} values "
                    f"not found in "
                    f"{parent_dataset}.{parent_column}"
                )

    if errors:

        print(
            "\nReferential integrity validation FAILED\n"
        )

        for error in errors:
            print(
                f"❌ {error}"
            )

        return False

    print(
        "Referential integrity validation PASSED"
    )

    return True


if __name__ == "__main__":

    if len(sys.argv) != 2:

        print(
            "Usage:\n"
            "python validation/run_validation.py "
            "<dataset_name>\n\n"
            "For referential integrity:\n"
            "python validation/run_validation.py "
            "referential_integrity"
        )

        sys.exit(1)

    dataset = sys.argv[1]

    if dataset == "referential_integrity":

        success = (
            validate_referential_integrity()
        )

    else:

        success = run_validation(
            dataset
        )

    if not success:
        sys.exit(1)