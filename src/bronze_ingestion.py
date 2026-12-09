
import json
import logging
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
INCREMENTAL_DIR = PROJECT_ROOT / "data" / "incremental"
METADATA_DIR = PROJECT_ROOT / "data" / "ingestion_metadata"

CONFIG_FILE = PROJECT_ROOT / "config" / "ingestion_config.json"
STATE_FILE = METADATA_DIR / "ingestion_state.json"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def load_json(file_path, default=None):

    if not file_path.exists():
        return default

    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)


def save_json(file_path, data):

    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_file = file_path.with_suffix(".tmp")

    with open(temporary_file, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=4)

    temporary_file.replace(file_path)


def load_configuration():

    configuration = load_json(CONFIG_FILE)

    if not configuration or "datasets" not in configuration:
        raise ValueError("Invalid ingestion configuration.")

    return configuration["datasets"]


def load_ingestion_state():

    return load_json(STATE_FILE, default={})


def normalize_key(series):

    return series.astype("string").str.strip()


def calculate_row_hash(dataframe, columns):

    hash_data = (
        dataframe[columns]
        .astype("string")
        .fillna("<NULL>")
    )

    return pd.util.hash_pandas_object(
        hash_data,
        index=False
    ).astype("uint64").astype("string")


def process_dataset(dataset_name, dataset_config, state):

    source_file = BRONZE_DIR / dataset_config["source_file"]
    primary_key = dataset_config["primary_key"]
    strategy = dataset_config["ingestion_strategy"]

    if strategy not in ("upsert", "append"):
        raise ValueError(
            f"Unsupported ingestion strategy: {strategy}"
        )

    if not source_file.exists():
        raise FileNotFoundError(
            f"Source file not found: {source_file}"
        )

    source_df = pd.read_csv(source_file)

    if primary_key not in source_df.columns:
        raise ValueError(
            f"{dataset_name}: Missing primary key {primary_key}"
        )

    if source_df[primary_key].isna().any():
        raise ValueError(
            f"{dataset_name}: Null primary keys found."
        )

    source_df[primary_key] = normalize_key(
        source_df[primary_key]
    )

    if source_df[primary_key].duplicated().any():
        raise ValueError(
            f"{dataset_name}: Duplicate primary keys found."
        )

    output_file = (
        INCREMENTAL_DIR / f"{dataset_name}_incremental.csv"
    )

    if output_file.exists():

        existing_df = pd.read_csv(output_file)

        if list(existing_df.columns) != list(source_df.columns):
            raise ValueError(
                f"{dataset_name}: Existing output schema "
                "does not match source schema."
            )

        existing_df[primary_key] = normalize_key(
            existing_df[primary_key]
        )

        if existing_df[primary_key].duplicated().any():
            raise ValueError(
                f"{dataset_name}: Existing output contains "
                "duplicate primary keys."
            )

    else:

        existing_df = pd.DataFrame(
            columns=source_df.columns
        )

    if strategy == "append" and not existing_df.empty:

        known_keys = set(existing_df[primary_key])

        new_records = source_df[
            ~source_df[primary_key].isin(known_keys)
        ].copy()

        updated_records = source_df.iloc[0:0].copy()

    elif strategy == "upsert" and not existing_df.empty:

        existing_indexed = existing_df.set_index(
            primary_key,
            drop=False
        )

        source_indexed = source_df.set_index(
            primary_key,
            drop=False
        )

        existing_keys = set(existing_indexed.index)
        source_keys = set(source_indexed.index)

        new_keys = source_keys - existing_keys

        common_keys = source_keys.intersection(existing_keys)

        new_records = source_df[
            source_df[primary_key].isin(new_keys)
        ].copy()

        columns = list(source_df.columns)

        old_rows = existing_indexed.loc[
            sorted(common_keys)
        ]

        new_rows = source_indexed.loc[
            sorted(common_keys)
        ]

        old_hashes = calculate_row_hash(
            old_rows,
            columns
        )

        new_hashes = calculate_row_hash(
            new_rows,
            columns
        )

        changed_keys = new_hashes.index[
            new_hashes.values != old_hashes.values
        ]

        updated_records = source_df[
            source_df[primary_key].isin(changed_keys)
        ].copy()

    else:

        new_records = source_df.copy()
        updated_records = source_df.iloc[0:0].copy()

    updated_keys = set(updated_records[primary_key])

    if strategy == "upsert":

        if not existing_df.empty and updated_keys:

            existing_df = existing_df[
                ~existing_df[primary_key].isin(updated_keys)
            ]

        final_df = pd.concat(
            [
                existing_df,
                new_records,
                updated_records
            ],
            ignore_index=True
        )

    else:

        final_df = pd.concat(
            [
                existing_df,
                new_records
            ],
            ignore_index=True
        )

    if len(new_records) > 0 or len(updated_records) > 0:

        INCREMENTAL_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        temporary_output = output_file.with_suffix(".tmp")

        final_df.to_csv(
            temporary_output,
            index=False
        )

        temporary_output.replace(output_file)

    state[dataset_name] = {
        "source_record_count": len(source_df),
        "last_processed_record_count": len(final_df),
        "new_records": len(new_records),
        "updated_records": len(updated_records)
    }

    logging.info(
        "%s | New: %s | Updated: %s | Total: %s",
        dataset_name,
        len(new_records),
        len(updated_records),
        len(final_df)
    )

    return len(new_records), len(updated_records)


def run_incremental_ingestion():

    logging.info(
        "Starting metadata-driven ingestion."
    )

    configurations = load_configuration()
    state = load_ingestion_state()

    total_new = 0
    total_updated = 0

    for dataset_name, dataset_config in configurations.items():

        try:

            new_count, updated_count = process_dataset(
                dataset_name,
                dataset_config,
                state
            )

            total_new += new_count
            total_updated += updated_count

            save_json(
                STATE_FILE,
                state
            )

        except Exception:

            logging.exception(
                "Failed processing dataset: %s",
                dataset_name
            )

            raise

    logging.info(
        "Ingestion completed | New: %s | Updated: %s",
        total_new,
        total_updated
    )


if __name__ == "__main__":

    run_incremental_ingestion()
