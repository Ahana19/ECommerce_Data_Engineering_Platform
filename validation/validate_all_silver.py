
import sys

from run_validation import (
    load_contract,
    run_validation,
    validate_referential_integrity
)


def validate_all_silver():

    print("=" * 60)
    print("SILVER LAYER VALIDATION STARTED")
    print("=" * 60)

    contract = load_contract()

    overall_success = True

    # Validate every dataset from the data contract
    for dataset_name in contract:

        print()
        print(f"Validating dataset: {dataset_name}")

        try:
            success = run_validation(dataset_name)

            if not success:
                overall_success = False

        except Exception as error:
            overall_success = False
            print(
                f"{dataset_name} validation ERROR: {error}"
            )

    # Referential integrity validation
    print()
    print("=" * 60)
    print("REFERENTIAL INTEGRITY VALIDATION")
    print("=" * 60)

    try:
        relationship_success = (
            validate_referential_integrity()
        )

        if not relationship_success:
            overall_success = False

    except Exception as error:
        overall_success = False
        print(
            f"Referential integrity ERROR: {error}"
        )

    # Final result
    print()
    print("=" * 60)

    if overall_success:
        print("SILVER LAYER VALIDATION PASSED")
    else:
        print("SILVER LAYER VALIDATION FAILED")

    print("=" * 60)

    return overall_success


if __name__ == "__main__":

    success = validate_all_silver()

    if not success:
        sys.exit(1)

    sys.exit(0)
