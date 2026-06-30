"""DatasetConfig instance for the Kaggle Retail Transaction Dataset."""

from functools import partial

from configs import DatasetConfig
from utils.validation import (
    check_null_rates,
    check_numeric_ranges,
    check_duplicate_rows,
    check_column_null_rate,
    check_value_in_range,
    check_amount_formula,
)

_REQUIRED_COLS = frozenset({
    "transaction_date", "customer_id", "product_id",
    "quantity", "unit_price", "total_amount",
})

_NUMERIC_COLS = ("quantity", "unit_price", "total_amount")


RETAIL_SALES = DatasetConfig(
    source_url=(
        "https://www.kaggle.com/api/v1/datasets/download"
        "/fahadrehman07/retail-transaction-dataset"
    ),
    column_map={
        "CustomerID":         "customer_id",
        "ProductID":          "product_id",
        "Quantity":           "quantity",
        "Price":              "unit_price",
        "TransactionDate":    "transaction_date",
        "PaymentMethod":      "payment_method",
        "StoreLocation":      "store_location",
        "ProductCategory":    "category",
        "DiscountApplied(%)": "discount_pct",
        "TotalAmount":        "total_amount",
    },
    required_cols=_REQUIRED_COLS,
    datasource="retail_transaction_dataset",
    target_table="raw_sales",
    insert_cols=[
        "transaction_date", "customer_id", "product_id", "category",
        "store_location", "quantity", "unit_price", "discount_pct",
        "total_amount", "payment_method", "datasource",
    ],
    date_cols=("transaction_date",),
    numeric_cols=_NUMERIC_COLS,
    high_water_mark_col="transaction_date",
    discount_col="discount_pct",
    discount_is_percent=True,
    validators=[
        partial(check_null_rates, cols=_REQUIRED_COLS),
        partial(check_numeric_ranges, cols=_NUMERIC_COLS),
        check_duplicate_rows,
        partial(check_column_null_rate, col="store_location"),
        partial(check_value_in_range, col="discount_pct", lo=0, hi=1),
        partial(check_amount_formula,
            amount_col="total_amount",
            qty_col="quantity",
            price_col="unit_price",
            discount_col="discount_pct",
        ),
    ],
)
