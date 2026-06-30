import logging

import pandas as pd

from configs import DatasetConfig

logger = logging.getLogger(__name__)


def detect_and_remap(df: pd.DataFrame, column_map: dict[str, str]) -> pd.DataFrame:
    """Rename source CSV columns to internal names; drop unrecognised columns."""
    rename = {src: dst for src, dst in column_map.items() if src in df.columns}
    df = df.rename(columns=rename)
    return df[[col for col in rename.values() if col in df.columns]]


def extract(csv_path: str, config: DatasetConfig) -> pd.DataFrame:
    """Read CSV and return a DataFrame with internal column names applied."""
    logger.info("Reading CSV: %s", csv_path)
    df = pd.read_csv(csv_path, encoding="utf-8", low_memory=False)
    logger.info("CSV columns found: %s", df.columns.tolist())

    missing_src = [src for src in config.column_map if src not in df.columns]
    if missing_src:
        logger.warning(
            "Expected columns NOT found in CSV: %s — update column_map if the "
            "dataset uses different header names.",
            missing_src,
        )

    return detect_and_remap(df, config.column_map)
