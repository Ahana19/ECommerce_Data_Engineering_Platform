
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

        # Isolate the ingestion engine.
        bronze_ingestion.BRONZE_DIR = bronze_dir
        bronze_ingestion.INCREMENTAL_DIR = incremental_dir
        bronze_ingestion.METADATA_DIR = metadata_dir
        bronze_ingestion.CONFIG_FILE = config_file
        bronze_ingestion.STATE_FILE = metadata_dir / "ingestion_state.json"

        # Select a dataset dynamically.
        dataset_name, dataset_config = next(iter(configuration.items()))

        source_file = bronze_dir / dataset_config["source_file"]
        primary_key = dataset_config["primary_key"]

        print("\nTEST 1: Initial ingestion")

        bronze_ingestion.run_incremental_ingestion()

        state_before_failure = load_json(
            bronze_ingestion.STATE_FILE
        )

        output_file = (
            incremental_dir / f"{dataset_name}_incremental.csv"
        )

        output_before_failure = output_file.read_bytes()

        # Introduce an invalid duplicate primary key.
        print("\nTEST 2: Introduce duplicate primary key")

        source_df = pd.read_csv(source_file)

        if source_df.empty:
            raise AssertionError("Selected dataset is empty.")

        invalid_df = pd.concat(
            [source_df, source_df.iloc[[0]]],
            ignore_index=True
        )

        invalid_df.to_csv(source_file, index=False)

        try:
            bronze_ingestion.run_incremental_ingestion()

        except ValueError as error:
            if "Duplicate primary keys" not in str(error):
                raise

            print("Expected ingestion failure: PASSED")

        else:
            raise AssertionError(
                "Pipeline accepted duplicate primary keys."
            )

        assert (
            load_json(bronze_ingestion.STATE_FILE)
            == state_before_failure
        ), "State changed after failed ingestion."

        assert (
            output_file.read_bytes()
            == output_before_failure
        ), "Existing output changed after failure."

        print("Failure state preservation: PASSED")

        # Restore valid source data.
        print("\nTEST 3: Correct source data and retry")

        shutil.copy2(
            ORIGINAL_BRONZE / dataset_config["source_file"],
            source_file
        )

        bronze_ingestion.run_incremental_ingestion()

        recovered_state = load_json(
            bronze_ingestion.STATE_FILE
        )

        assert (
            recovered_state[dataset_name]["new_records"] == 0
        ), "Unexpected new records after recovery."

        assert (
            recovered_state[dataset_name]["updated_records"] == 0
        ), "Unexpected updates after recovery."

        recovered_output = pd.read_csv(output_file)

        original_output = pd.read_csv(
            ORIGINAL_BRONZE / dataset_config["source_file"]
        )

        assert len(recovered_output) == len(original_output), (
            "Recovered output has an incorrect row count."
        )

        assert not recovered_output[primary_key].duplicated().any(), (
            "Duplicate primary keys found after recovery."
        )

        print("Recovery after failure: PASSED")

        # Verify another execution remains idempotent.
        print("\nTEST 4: Repeat recovered ingestion")

        bronze_ingestion.run_incremental_ingestion()

        final_state = load_json(
            bronze_ingestion.STATE_FILE
        )

        assert final_state[dataset_name]["new_records"] == 0
        assert final_state[dataset_name]["updated_records"] == 0

        print("\nALL RECOVERY TESTS PASSED")
        print(f"Dataset tested: {dataset_name}")
        print("Failure detection: PASSED")
        print("State preservation: PASSED")
        print("Recovery after correction: PASSED")
        print("Duplicate prevention: PASSED")
        print("Original project data: UNCHANGED")


if __name__ == "__main__":
    run_test()
