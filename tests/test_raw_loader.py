"""Unit tests for the pipeline ETL steps — no DB required."""

import logging

import pandas as pd
import pytest

from jobs.bronze.extract import detect_and_remap
from jobs.bronze.validate import validate_schema, validate_quality
from configs.retail_sales import RETAIL_SALES


def _make_df(**kwargs) -> pd.DataFrame:
    return pd.DataFrame([kwargs])


def _full_internal_row(**overrides) -> pd.DataFrame:
    """One-row DataFrame with all required columns present."""
    base = {col: "x" for col in RETAIL_SALES.required_cols}
    base.update(overrides)
    return pd.DataFrame([base])


def _numeric_df(n: int = 100, null_count: int = 0, dupe_count: int = 0) -> pd.DataFrame:
    """Post-transform DataFrame for quality checks.

    dupe_count trailing rows are exact copies of row 0 to trigger the
    fully-identical-row duplicate check.
    """
    rows = []
    for i in range(n):
        is_dupe = dupe_count > 0 and i >= (n - dupe_count)
        rows.append({
            "transaction_date": pd.Timestamp("2024-01-01") if i >= null_count else None,
            "customer_id": "C0" if is_dupe else f"C{i}",
            "product_id": "P0" if is_dupe else f"P{i}",
            "quantity": 1.0,
            "unit_price": 10.0 if is_dupe else float(i + 1),
            "total_amount": 10.0 if is_dupe else float(i + 1),
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# detect_and_remap
# ---------------------------------------------------------------------------

def test_all_expected_columns_remapped():
    row = {col: f"val_{i}" for i, col in enumerate(RETAIL_SALES.column_map)}
    result = detect_and_remap(_make_df(**row), RETAIL_SALES.column_map)
    assert set(result.columns) == set(RETAIL_SALES.column_map.values())


def test_output_has_no_original_column_names():
    row = {col: "x" for col in RETAIL_SALES.column_map}
    result = detect_and_remap(_make_df(**row), RETAIL_SALES.column_map)
    for original_name in RETAIL_SALES.column_map:
        assert original_name not in result.columns


def test_extra_columns_are_dropped():
    row = {col: "x" for col in RETAIL_SALES.column_map}
    row["UnknownExtraColumn"] = "extra"
    result = detect_and_remap(_make_df(**row), RETAIL_SALES.column_map)
    assert "UnknownExtraColumn" not in result.columns


def test_missing_columns_handled_gracefully():
    partial = {"CustomerID": "C1", "ProductID": "P1", "TransactionDate": "2024-01-01"}
    result = detect_and_remap(_make_df(**partial), RETAIL_SALES.column_map)
    assert "customer_id" in result.columns
    assert "product_id" in result.columns
    assert "transaction_date" in result.columns
    assert "store_location" not in result.columns


def test_row_count_preserved():
    rows = [{col: f"val_{i}_{col}" for col in RETAIL_SALES.column_map} for i in range(10)]
    result = detect_and_remap(pd.DataFrame(rows), RETAIL_SALES.column_map)
    assert len(result) == 10


def test_discount_column_renamed():
    row = {col: "x" for col in RETAIL_SALES.column_map}
    result = detect_and_remap(_make_df(**row), RETAIL_SALES.column_map)
    assert "discount_pct" in result.columns
    assert "DiscountApplied(%)" not in result.columns


def test_empty_dataframe_returns_empty_with_mapped_columns():
    empty = pd.DataFrame(columns=list(RETAIL_SALES.column_map.keys()))
    result = detect_and_remap(empty, RETAIL_SALES.column_map)
    assert len(result) == 0
    assert set(result.columns) == set(RETAIL_SALES.column_map.values())


# ---------------------------------------------------------------------------
# validate_schema
# ---------------------------------------------------------------------------

def test_validate_schema_passes_when_all_required_present():
    validate_schema(_full_internal_row(), RETAIL_SALES)


def test_validate_schema_raises_on_missing_required_column():
    df = _full_internal_row().drop(columns=["customer_id"])
    with pytest.raises(ValueError, match="customer_id"):
        validate_schema(df, RETAIL_SALES)


def test_validate_schema_raises_listing_all_missing():
    df = _full_internal_row().drop(columns=["customer_id", "total_amount"])
    with pytest.raises(ValueError) as exc:
        validate_schema(df, RETAIL_SALES)
    assert "customer_id" in str(exc.value)
    assert "total_amount" in str(exc.value)


# ---------------------------------------------------------------------------
# validate_quality
# ---------------------------------------------------------------------------

def test_validate_quality_passes_clean_data():
    validate_quality(_numeric_df(n=100), RETAIL_SALES)


def test_validate_quality_raises_on_high_null_rate():
    df = _numeric_df(n=100, null_count=10)
    with pytest.raises(ValueError, match="transaction_date"):
        validate_quality(df, RETAIL_SALES)


def test_validate_quality_passes_within_null_threshold():
    validate_quality(_numeric_df(n=100, null_count=4), RETAIL_SALES)


def test_validate_quality_warns_on_duplicates(caplog):
    df = _numeric_df(n=10, dupe_count=3)
    with caplog.at_level(logging.WARNING, logger="utils.validation"):
        validate_quality(df, RETAIL_SALES)
    assert any("identical" in r.message.lower() for r in caplog.records)


# store_location (extra validator)
def test_validate_quality_raises_on_store_location_nulls():
    df = _numeric_df(n=100)
    df["store_location"] = None
    with pytest.raises(ValueError, match="store_location"):
        validate_quality(df, RETAIL_SALES)


def test_validate_quality_passes_store_location_within_threshold():
    df = _numeric_df(n=100)
    df["store_location"] = "CA"
    df.loc[:3, "store_location"] = None
    validate_quality(df, RETAIL_SALES)


# Numeric range guards
def test_validate_quality_raises_on_non_positive_quantity():
    df = _numeric_df(n=100)
    df["quantity"] = -1.0
    with pytest.raises(ValueError, match="quantity"):
        validate_quality(df, RETAIL_SALES)


def test_validate_quality_raises_on_discount_out_of_range():
    df = _numeric_df(n=100)
    df["discount_pct"] = 1.5
    with pytest.raises(ValueError, match="discount_pct"):
        validate_quality(df, RETAIL_SALES)


def test_validate_quality_passes_zero_discount():
    df = _numeric_df(n=100)
    df["discount_pct"] = 0.0
    validate_quality(df, RETAIL_SALES)


# Cross-column consistency (extra validator)
def test_validate_quality_raises_on_amount_mismatch():
    df = _numeric_df(n=100)
    df["quantity"] = 2.0
    df["unit_price"] = 10.0
    df["discount_pct"] = 0.0
    df["total_amount"] = 999.0
    with pytest.raises(ValueError, match="total_amount"):
        validate_quality(df, RETAIL_SALES)


def test_validate_quality_passes_consistent_amounts():
    df = _numeric_df(n=100)
    df["quantity"] = 2.0
    df["unit_price"] = 10.0
    df["discount_pct"] = 0.1
    df["total_amount"] = 18.0  # 2 × 10 × 0.9
    validate_quality(df, RETAIL_SALES)
