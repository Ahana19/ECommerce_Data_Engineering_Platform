import pandas as pd
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SILVER_DIR = (
    PROJECT_ROOT
    / "data"
    / "silver"
)

REPORT_DIR = (
    PROJECT_ROOT
    / "data"
    / "quality_reports"
)


DATASETS = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
    "events"
]


def generate_report(dataset_name):

    file_path = (
        SILVER_DIR
        / f"{dataset_name}.csv"
    )

    if not file_path.exists():
        print(
            f"Dataset not found: {file_path}"
        )
        return

    df = pd.read_csv(file_path)

    report_rows = []

    for column in df.columns:

        report_rows.append(
            {
                "dataset": dataset_name,
                "column": column,
                "row_count": len(df),
                "null_count": int(
                    df[column].isna().sum()
                ),
                "null_percentage": round(
                    (
                        df[column].isna().sum()
                        / len(df)
                    ) * 100,
                    2
                ),
                "unique_count": int(
                    df[column].nunique(
                        dropna=True
                    )
                ),
                "duplicate_count": int(
                    df[column].duplicated().sum()
                )
            }
        )

    report = pd.DataFrame(
        report_rows
    )

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = (
        REPORT_DIR
        / f"{dataset_name}_quality_report.csv"
    )

    report.to_csv(
        output_file,
        index=False
    )

    print(
        f"Quality report created: "
        f"{output_file}"
    )


def generate_all_reports():

    for dataset in DATASETS:

        generate_report(
            dataset
        )


if __name__ == "__main__":

    generate_all_reports()