
import json
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src import bronze_ingestion


ORIGINAL_BRONZE = PROJECT_ROOT / "data" / "bronze"
ORIGINAL_CONFIG = PROJECT_ROOT / "config" / "ingestion_config.json"


def load_json(path):
    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


def expect_failure(expected_exception, description):

    try:
        bronze_ingestion.run_incremental_ingestion()

    except expected_exception:
        print(f"{description}: PASSED")
        return

    except Exception as error:
        raise AssertionError(
            f"{description}: Unexpected exception: {error}"
        ) from error

    raise AssertionError(
        f"{description}: Pipeline accepted invalid input."
    )


def run_test():

    with tempfile.TemporaryDirectory() as temporary_directory:

        test_root = Path(temporary_directory)

        bronze_dir = test_root / "bronze"
        incremental_dir = test_root / "incremental"
        metadata_dir = test_root / "metadata"

        bronze_dir.mkdir()
        incremental_dir.mkdir()
        metadata_dir.mkdir()

        configuration = load_json(ORIGINAL_CONFIG)["datasets"]

        # Copy all configured source files.
        for dataset_config in configuration.values():

            source_file = ORIGINAL_BRONZE / dataset_config["source_file"]

            if not source_file.exists():
                raise FileNotFoundError(source_file)

            shutil.copy2(
                source_file,
                bronze_dir / source_file.name
            )

        config_file = test_root / "ingestion_config.json"
        shutil.copy2(ORIGINAL_CONFIG, config_file)

        # Redirect the ingestion engine to isolated test directories.
        bronze_ingestion.BRONZE_DIR = bronze_dir
        bronze_ingestion.INCREMENTAL_DIR = incremental_dir
        bronze_ingestion.METADATA_DIR = metadata_dir
        bronze_ingestion.CONFIG_FILE = config_file
        bronze_ingestion.STATE_FILE = metadata_dir / "ingestion_state.json"

        # Select a dataset dynamically from configuration.
        dataset_name, dataset_config = next(iter(configuration.items()))

        source_file = bronze_dir / dataset_config["source_file"]
        primary_key = dataset_config["primary_key"]

        print("\nTEST 1: Establish valid ingestion baseline")

        bronze_ingestion.run_incremental_ingestion()

        state_file = bronze_ingestion.STATE_FILE
        output_file = incremental_dir / (
            f"{dataset_name}_incremental.csv"
        )

        baseline_state = load_json(state_file)
        baseline_output = output_file.read_bytes()

        # Test missing source file.
        print("\nTEST 2: Missing source file detection")

        backup_file = source_file.with_suffix(".backup")
        source_file.rename(backup_file)

        try:
            expect_failure(
                FileNotFoundError,
                "Missing source file detection"
            )

            assert load_json(state_file) == baseline_state, (
                "Ingestion state changed after missing source failure."
            )

            assert output_file.read_bytes() == baseline_output, (
                "Existing output changed after missing source failure."
            )

            print("State preservation after missing file: PASSED")

        finally:
            backup_file.rename(source_file)

        # Test duplicate primary key detection.
        print("\nTEST 3: Duplicate primary key detection")

        source_df = pd.read_csv(source_file)

        if source_df.empty:
            raise AssertionError(
                "Cannot test duplicate keys on an empty dataset."
            )

        duplicated_row = source_df.iloc[[0]]

        invalid_df = pd.concat(
            [source_df, duplicated_row],
            ignore_index=True
        )

        invalid_df.to_csv(source_file, index=False)

        try:
            expect_failure(
                ValueError,
                "Duplicate primary key detection"
            )

            assert load_json(state_file) == baseline_state, (
                "Ingestion state changed after duplicate key failure."
            )

            assert output_file.read_bytes() == baseline_output, (
                "Existing output changed after duplicate key failure."
            )

            print("State preservation after duplicate key failure: PASSED")

        finally:
            shutil.copy2(
                ORIGINAL_BRONZE / dataset_config["source_file"],
                source_file
            )

        print("\nALL FAILURE HANDLING TESTS PASSED")
        print("Missing source detection: PASSED")
        print("Duplicate primary key detection: PASSED")
        print("State preservation: PASSED")
        print("Existing output preservation: PASSED")
        print("Original project data: UNCHANGED")


if __name__ == "__main__":
    run_test()
