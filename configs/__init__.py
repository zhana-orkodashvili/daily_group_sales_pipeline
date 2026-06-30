from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

import pandas as pd


@dataclass
class DatasetConfig:
    """Single source of truth for a dataset's ingestion behaviour.

    Each dataset (one per file in configs/) owns its column mapping, DB target,
    type transforms, and quality validators. The generic bronze pipeline reads
    these fields rather than hardcoding any dataset-specific logic.
    """
    # Download
    source_url: str

    # Column mapping: CSV header → internal name
    column_map: dict[str, str]

    # Required internal column names — validated before transform
    required_cols: frozenset[str]

    # DB target
    datasource: str
    target_table: str
    insert_cols: list[str]

    # Transform options
    date_cols: tuple[str, ...] = ()
    numeric_cols: tuple[str, ...] = ()
    discount_col: str | None = None
    discount_is_percent: bool = False

    # Incremental load: column to compare against MAX(col) already in
    # target_table. Rows with a strictly greater value are appended; nothing
    # is truncated. None means full reload (TRUNCATE + INSERT) every run.
    high_water_mark_col: str | None = None

    # Dataset-specific hooks
    extra_transforms: list[Callable[[pd.DataFrame], pd.DataFrame]] = field(default_factory=list)
    validators: list[Callable[[pd.DataFrame], None]] = field(default_factory=list)
