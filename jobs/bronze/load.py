"""Write a transformed DataFrame to the target Bronze table."""

import logging

import pandas as pd

from configs import DatasetConfig
from utils import get_conn, execute_values

logger = logging.getLogger(__name__)


def load(df: pd.DataFrame, config: DatasetConfig) -> None:
    """Insert new rows from the transformed DataFrame into the target table.

    If config.high_water_mark_col is set, only rows strictly newer than the
    current MAX(high_water_mark_col) already in the table are inserted — an
    incremental append, no TRUNCATE. Otherwise the table is truncated and
    fully reloaded every run.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            if config.high_water_mark_col:
                col = config.high_water_mark_col
                cur.execute(f"SELECT MAX({col}) FROM {config.target_table}")
                watermark = cur.fetchone()[0]
                if watermark is not None:
                    before = len(df)
                    df = df[pd.to_datetime(df[col]) > pd.Timestamp(watermark)]
                    logger.info(
                        "High-water mark %s=%s: %d of %d rows are new",
                        col, watermark, len(df), before,
                    )
            else:
                cur.execute(f"TRUNCATE TABLE {config.target_table}")

            records = df.where(pd.notnull(df), None).values.tolist()

            if not records:
                if config.high_water_mark_col:
                    logger.info(
                        "No new rows past the high-water mark for %s", config.target_table
                    )
                    return
                raise ValueError(
                    f"DataFrame produced 0 rows for '{config.target_table}'. "
                    "Check that column_map matches the actual CSV headers."
                )
            logger.info("Parsed %d rows for %s", len(records), config.target_table)

            execute_values(
                cur,
                f"INSERT INTO {config.target_table} ({', '.join(config.insert_cols)}) VALUES %s",
                records,
                page_size=2000,
            )

    logger.info("Loaded %d rows into %s", len(records), config.target_table)
