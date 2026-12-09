import sys
from pathlib import Path

import duckdb


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATABASE_FILE = (
    PROJECT_ROOT
    / "data"
    / "warehouse"
    / "ecommerce.duckdb"
)


def run_query(query):

    connection = duckdb.connect(
        str(DATABASE_FILE),
        read_only=True
    )

    try:
        result = connection.execute(
            query
        ).fetchdf()

        print(result.to_string(index=False))

    finally:
        connection.close()


if __name__ == "__main__":

    if len(sys.argv) < 2:

        print(
            "Usage:\n"
            "python sql/run_query.py "
            "\"SELECT ...\""
        )

        sys.exit(1)

    query = " ".join(
        sys.argv[1:]
    )

    run_query(query)