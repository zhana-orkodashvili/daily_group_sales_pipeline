"""Generic data quality check primitives — dataset-agnostic."""

import logging

import pandas as pd

logger = logging.getLogger(__name__)

_NULL_RATE_LIMIT = 0.05


def check_null_rates(
    df: pd.DataFrame,
    cols: frozenset[str],
    limit: float = _NULL_RATE_LIMIT,
) -> None:
    """Raise if any column in *cols* exceeds the null rate limit."""
    n = len(df)
    for col in cols:
        if col not in df.columns:
            continue
        null_rate = df[col].isna().sum() / n
        if null_rate > limit:
            raise ValueError(
                f"Column '{col}' has {null_rate:.1%} null/unparseable values "
                f"(limit: {limit:.0%}). Source data may be corrupt."
            )


def check_numeric_ranges(
    df: pd.DataFrame,
    cols: tuple[str, ...],
    limit: float = _NULL_RATE_LIMIT,
) -> None:
    """Raise if any column in *cols* has too many non-positive values."""
    n = len(df)
    for col in cols:
        if col not in df.columns:
            continue
        bad_rate = (df[col].notna() & (df[col] <= 0)).sum() / n
        if bad_rate > limit:
            raise ValueError(
                f"Column '{col}' has {bad_rate:.1%} non-positive values — "
                "expected strictly positive numbers."
            )


def check_column_null_rate(
    df: pd.DataFrame,
    col: str,
    limit: float = _NULL_RATE_LIMIT,
) -> None:
    """Raise if a single column exceeds the null rate limit."""
    if col not in df.columns:
        return
    null_rate = df[col].isna().sum() / len(df)
    if null_rate > limit:
        raise ValueError(
            f"Column '{col}' is null for {null_rate:.1%} of rows "
            f"(limit: {limit:.0%})."
        )


def check_value_in_range(
    df: pd.DataFrame,
    col: str,
    lo: float,
    hi: float,
    limit: float = _NULL_RATE_LIMIT,
) -> None:
    """Raise if too many non-null values in *col* fall outside [lo, hi]."""
    if col not in df.columns:
        return
    bad_rate = (df[col].notna() & ((df[col] < lo) | (df[col] > hi))).sum() / len(df)
    if bad_rate > limit:
        raise ValueError(
            f"Column '{col}' has {bad_rate:.1%} values outside [{lo}, {hi}] "
            f"(limit: {limit:.0%})."
        )


def check_amount_formula(
    df: pd.DataFrame,
    *,
    amount_col: str,
    qty_col: str,
    price_col: str,
    discount_col: str,
    tolerance: float = 0.02,
    mismatch_limit: float = 0.05,
) -> None:
    """Raise if amount_col diverges from qty × price × (1 − discount) for too many rows."""
    needed = {amount_col, qty_col, price_col, discount_col}
    if not needed.issubset(df.columns):
        return
    valid = df[list(needed)].notna().all(axis=1)
    sub = df[valid]
    if not len(sub):
        return
    expected = sub[qty_col] * sub[price_col] * (1 - sub[discount_col])
    rel_diff = (sub[amount_col] - expected).abs() / expected.clip(lower=1e-9)
    mismatch_rate = (rel_diff > tolerance).sum() / len(sub)
    if mismatch_rate > mismatch_limit:
        raise ValueError(
            f"{mismatch_rate:.1%} of rows have {amount_col} that doesn't match "
            f"{qty_col} × {price_col} × (1 − {discount_col}) within {tolerance:.0%}."
        )


def check_duplicate_rows(df: pd.DataFrame) -> None:
    """Warn if fully identical rows are present."""
    n_dupes = int(df.duplicated().sum())
    if n_dupes:
        logger.warning(
            "%d fully identical rows in CSV — %.1f%% of total; "
            "possible file corruption or accidental concatenation.",
            n_dupes, 100 * n_dupes / len(df),
        )
