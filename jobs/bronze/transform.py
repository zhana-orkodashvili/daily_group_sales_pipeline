"""Normalise types and apply dataset-specific transforms to a raw DataFrame."""

import pandas as pd

from configs import DatasetConfig


def transform(df: pd.DataFrame, config: DatasetConfig) -> pd.DataFrame:
    """Normalise types and apply dataset-specific transforms; return insert-ready DataFrame."""
    for col in config.date_cols:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    if config.discount_col and config.discount_col in df.columns:
        df[config.discount_col] = pd.to_numeric(df[config.discount_col], errors="coerce").fillna(0)
        if config.discount_is_percent:
            df[config.discount_col] = df[config.discount_col] / 100

    for col in config.numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    for fn in config.extra_transforms:
        df = fn(df)

    df["datasource"] = config.datasource

    for col in config.insert_cols:
        if col not in df.columns:
            df[col] = None

    return df[config.insert_cols]
