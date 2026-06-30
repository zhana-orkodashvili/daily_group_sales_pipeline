"""
Bronze layer entry points.

Exposes two pipeline steps used by the DAG:
  run_validate — extract + schema-check + quality-check without writing to the DB
  run_load     — extract + transform + insert into the target table
"""

from configs import DatasetConfig
from jobs.bronze.extract import extract
from jobs.bronze.transform import transform
from jobs.bronze.validate import validate_schema, validate_quality
from jobs.bronze.load import load


def run_validate(csv_path: str, config: DatasetConfig) -> None:
    """Validate a downloaded CSV against *config* without loading it.

    Runs schema validation on the raw extract, then quality checks on the
    transformed DataFrame. Raises ValueError on the first failed check.
    """
    df = extract(csv_path, config)
    validate_schema(df, config)
    validate_quality(transform(df, config), config)


def run_load(csv_path: str, config: DatasetConfig) -> None:
    """Transform *csv_path* and bulk-insert it into the target table."""
    load(transform(extract(csv_path, config), config), config)
