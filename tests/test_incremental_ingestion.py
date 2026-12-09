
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

        bronze_ingestion.BRONZE_DIR = bronze_dir
        bronze_ingestion.INCREMENTAL_DIR = incremental_dir
        bronze_ingestion.METADATA_DIR = metadata_dir
        bronze_ingestion.CONFIG_FILE = config_file
        bronze_ingestion.STATE_FILE = metadata_dir / "ingestion_state.json"

        print("\nTEST 1: Initial ingestion")

        bronze_ingestion.run_incremental_ingestion()

        upsert_datasets = [
            (name, settings)
            for name, settings in configuration.items()
            if settings["ingestion_strategy"] == "upsert"
        ]

        if not upsert_datasets:
            raise AssertionError("No upsert dataset is configured.")

        dataset_name, dataset_config = upsert_datasets[0]

        primary_key = dataset_config["primary_key"]
        source_file = bronze_dir / dataset_config["source_file"]

        source_df = pd.read_csv(source_file)

        non_key_columns = [
            column
            for column in source_df.columns
            if column != primary_key
        ]

        if source_df.empty or not non_key_columns:
            raise AssertionError(
                f"{dataset_name} cannot be used for update testing."
            )

        selected_column = non_key_columns[0]

        # Preserve the primary key of the record being modified.
        selected_key = str(source_df.loc[0, primary_key])

        original_value = source_df.loc[0, selected_column]

        if pd.isna(original_value):
            updated_value = "incremental_test_value"
        else:
            updated_value = str(original_value) + "_updated"

        source_df.loc[0, selected_column] = updated_value

        print(f"\nTEST 2: Modify an existing record in {dataset_name}")

        source_df.to_csv(source_file, index=False)

        bronze_ingestion.run_incremental_ingestion()

        state = load_json(bronze_ingestion.STATE_FILE)
        dataset_state = state[dataset_name]

        assert dataset_state["new_records"] == 0
        assert dataset_state["updated_records"] == 1

        output_file = (
            incremental_dir / f"{dataset_name}_incremental.csv"
        )

        output_df = pd.read_csv(output_file)

        assert len(output_df) == len(source_df), (
            "Record count changed after updating an existing record."
        )

        # Find the updated record by its configured primary key.
        matching_records = output_df[
            output_df[primary_key].astype("string").str.strip()
            == selected_key
        ]

        assert len(matching_records) == 1, (
            "Updated record is missing or duplicated."
        )

        actual_value = str(
            matching_records.iloc[0][selected_column]
        )

        assert actual_value == str(updated_value), (
            "Updated value was not written correctly."
        )

        print("\nTEST 3: Run ingestion again")

        bronze_ingestion.run_incremental_ingestion()

        state = load_json(bronze_ingestion.STATE_FILE)
        dataset_state = state[dataset_name]

        assert dataset_state["new_records"] == 0
        assert dataset_state["updated_records"] == 0

        print("\nALL UPDATE TESTS PASSED")
        print(f"Dataset tested: {dataset_name}")
        print("Update detection: PASSED")
        print("Updated record verification: PASSED")
        print("Duplicate prevention: PASSED")
        print("Repeated ingestion: PASSED")
        print("Original project data: UNCHANGED")


if __name__ == "__main__":
    run_test()
