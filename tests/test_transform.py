"""Unit tests for the Bronze transform step — no DB required."""

import pandas as pd
import pytest

from configs.retail_sales import RETAIL_SALES
from jobs.bronze.transform import transform


def _df(**overrides) -> pd.DataFrame:
    """One-row DataFrame with internal column names (post-extract, pre-transform)."""
    base = {
        "transaction_date": "2024-01-15",
        "customer_id": "C001",
        "product_id": "P001",
        "category": "Electronics",
        "store_location": "123 Main St, Springfield, IL 62701",
        "quantity": "2",
        "unit_price": "10.00",
        "discount_pct": "10",
        "total_amount": "18.00",
        "payment_method": "Cash",
    }
    base.update(overrides)
    return pd.DataFrame([base])


# ── output shape ─────────────────────────────────────────────────────────────

def test_output_columns_match_insert_cols():
    assert list(transform(_df(), RETAIL_SALES).columns) == RETAIL_SALES.insert_cols


def test_datasource_stamped():
    assert transform(_df(), RETAIL_SALES)["datasource"].iloc[0] == RETAIL_SALES.datasource


# ── discount normalisation ────────────────────────────────────────────────────

def test_discount_divided_by_100():
    assert transform(_df(discount_pct="10"), RETAIL_SALES)["discount_pct"].iloc[0] == pytest.approx(0.10)


def test_discount_zero_stays_zero():
    assert transform(_df(discount_pct="0"), RETAIL_SALES)["discount_pct"].iloc[0] == pytest.approx(0.0)


def test_missing_discount_coerced_to_zero():
    assert transform(_df(discount_pct=""), RETAIL_SALES)["discount_pct"].iloc[0] == pytest.approx(0.0)


# ── date parsing ──────────────────────────────────────────────────────────────

def test_date_parsed_to_datetime():
    result = transform(_df(transaction_date="2024-06-01"), RETAIL_SALES)
    assert pd.api.types.is_datetime64_any_dtype(result["transaction_date"])


def test_invalid_date_becomes_nat():
    result = transform(_df(transaction_date="not-a-date"), RETAIL_SALES)
    assert pd.isna(result["transaction_date"].iloc[0])


# ── numeric coercion ──────────────────────────────────────────────────────────

def test_quantity_coerced_to_float():
    assert transform(_df(quantity="3"), RETAIL_SALES)["quantity"].iloc[0] == pytest.approx(3.0)


def test_non_numeric_quantity_becomes_nan():
    assert pd.isna(transform(_df(quantity="bad"), RETAIL_SALES)["quantity"].iloc[0])
