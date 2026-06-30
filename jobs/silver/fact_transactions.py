"""
Build fact_transactions (Silver layer): one cleaned row per source transaction.

Reads raw_sales (Bronze), resolves store_id and product_id by joining to the
current active dimension versions, drops rows with missing keys or zero/null
amounts, and coalesces nullable metrics.

All downstream Gold tasks (daily_sales_agg, store_lfl) read from this table.
The dimension join happens once here — not repeated in every Gold query.
"""

import logging

from utils import get_conn

logger = logging.getLogger(__name__)

_INSERT_SQL = """
INSERT INTO fact_transactions (
    transaction_date, store_id, product_id, customer_id,
    quantity, unit_price, discount_pct, total_amount, payment_method
)
SELECT
    DATE(rs.transaction_date),
    ds.store_id,
    dp.product_id,
    rs.customer_id,
    COALESCE(rs.quantity,     0),
    COALESCE(rs.unit_price,   0),
    COALESCE(rs.discount_pct, 0),
    rs.total_amount,
    rs.payment_method
FROM raw_sales rs
JOIN dim_store   ds ON TRIM(rs.store_location) = ds.location     AND ds.is_current = TRUE
JOIN dim_product dp ON TRIM(rs.product_id)     = dp.product_code AND dp.is_current = TRUE
WHERE rs.transaction_date IS NOT NULL
  AND rs.store_location   IS NOT NULL
  AND rs.product_id       IS NOT NULL
  AND rs.customer_id      IS NOT NULL
  AND rs.total_amount     IS NOT NULL
  AND rs.total_amount     > 0
  AND DATE(rs.transaction_date) NOT IN (
      SELECT DISTINCT transaction_date FROM fact_transactions
  )
"""


def populate_fact_transactions() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fact_transactions")
            already_loaded = cur.fetchone()[0]
        with conn.cursor() as cur:
            cur.execute(_INSERT_SQL)
            rows_affected = cur.rowcount

    if rows_affected == 0:
        if already_loaded == 0:
            raise ValueError(
                "fact_transactions: 0 rows inserted on first load. "
                "Check that dim_store and dim_product are populated and "
                "that raw_sales contains valid transactions."
            )
        logger.info("fact_transactions: no new transaction dates to load")
        return
    logger.info("fact_transactions: inserted %d rows", rows_affected)
