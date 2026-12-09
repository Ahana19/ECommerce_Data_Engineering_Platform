import pandas as pd


class DataValidator:

    def __init__(self, dataframe, dataset_name):
        self.df = dataframe
        self.dataset_name = dataset_name
        self.errors = []

    def required_columns(self, columns):
        for column in columns:
            if column not in self.df.columns:
                self.errors.append(
                    f"Missing required column: {column}"
                )

    def not_null(self, columns):
        for column in columns:
            if column not in self.df.columns:
                continue

            null_count = self.df[column].isna().sum()

            if null_count > 0:
                self.errors.append(
                    f"{column} contains {null_count} null values"
                )

    def unique(self, columns):
        for column in columns:
            if column not in self.df.columns:
                continue

            duplicate_count = self.df[column].duplicated().sum()

            if duplicate_count > 0:
                self.errors.append(
                    f"{column} contains {duplicate_count} duplicates"
                )

    def duplicate_rows(self):
        duplicate_count = self.df.duplicated().sum()

        if duplicate_count > 0:
            self.errors.append(
                f"Found {duplicate_count} duplicate rows"
            )

    def data_types(self, type_rules):
        for column, expected_type in type_rules.items():

            if column not in self.df.columns:
                continue

            series = self.df[column]

            if expected_type == "numeric":

                converted = pd.to_numeric(
                    series,
                    errors="coerce"
                )

                invalid_count = (
                    converted.isna() & series.notna()
                ).sum()

            elif expected_type == "string":

                invalid_count = 0

            elif expected_type == "date":

                converted = pd.to_datetime(
                    series,
                    errors="coerce"
                )

                invalid_count = (
                    converted.isna() & series.notna()
                ).sum()

            else:

                self.errors.append(
                    f"Unknown data type rule for {column}: "
                    f"{expected_type}"
                )

                continue

            if invalid_count > 0:
                self.errors.append(
                    f"{column} contains {invalid_count} "
                    f"invalid {expected_type} values"
                )

    def allowed_values(self, column, allowed):
        if column not in self.df.columns:
            return

        invalid_values = (
            set(self.df[column].dropna())
            - set(allowed)
        )

        if invalid_values:
            self.errors.append(
                f"{column} contains invalid values: "
                f"{sorted(invalid_values)}"
            )

    def range_check(
        self,
        column,
        minimum=None,
        maximum=None,
        exclusive_minimum=False,
        exclusive_maximum=False
    ):
        if column not in self.df.columns:
            return

        series = pd.to_numeric(
            self.df[column],
            errors="coerce"
        )

        invalid_mask = pd.Series(
            False,
            index=self.df.index
        )

        if minimum is not None:

            if exclusive_minimum:
                invalid_mask |= series <= minimum
            else:
                invalid_mask |= series < minimum

        if maximum is not None:

            if exclusive_maximum:
                invalid_mask |= series >= maximum
            else:
                invalid_mask |= series > maximum

        invalid_mask &= series.notna()

        invalid_count = invalid_mask.sum()

        if invalid_count > 0:
            self.errors.append(
                f"{column} contains {invalid_count} "
                f"values outside the allowed range"
            )

    def validate(self):
        if self.errors:

            print(
                f"\n{self.dataset_name} validation FAILED\n"
            )

            for error in self.errors:
                print(f"❌ {error}")

            return False

        print(
            f"{self.dataset_name} validation PASSED"
        )

        return True