"""Schema and data-quality validation for the bronze ingest step."""

import pandas as pd

from configs import DatasetConfig


def validate_schema(df: pd.DataFrame, config: DatasetConfig) -> None:
    """Raise if any required column is absent after column mapping."""
    missing = config.required_cols - set(df.columns)
    if missing:
        raise ValueError(
            f"Required columns missing after mapping: {sorted(missing)}. "
            "Update column_map if the dataset header names changed."
        )


def validate_quality(df: pd.DataFrame, config: DatasetConfig) -> None:
    """Run all validators declared by the dataset config."""
    for fn in config.validators:
        fn(df)
