"""
Build daily_sales_agg (Gold): aggregate fact_transactions by (date, store, product).

Reads from fact_transactions (Silver) — surrogate keys are already resolved and
data is already cleaned, so no joins or COALESCEs are needed here.

Incremental: only sale_dates not yet present in daily_sales_agg are aggregated.

Metrics
-------
- total_revenue           : SUM(total_amount)
- total_quantity          : SUM(quantity)
- total_transactions      : COUNT(*)
- unique_customers        : COUNT(DISTINCT customer_id)
- weighted_avg_discount   : SUM(total_amount * discount_pct) / SUM(total_amount)
"""

import logging

from utils import get_conn

logger = logging.getLogger(__name__)

_INSERT_SQL = """INSERT INTO daily_sales_agg (
    sale_date,
    store_id,
    product_id,
    total_revenue,
    total_quantity,
    total_transactions,
    unique_customers,
    weighted_avg_discount
)
SELECT
    transaction_date                                              AS sale_date,
    store_id,
    product_id,
    SUM(total_amount)                                            AS total_revenue,
    SUM(quantity)                                                AS total_quantity,
    COUNT(*)                                                     AS total_transactions,
    COUNT(DISTINCT customer_id)                                  AS unique_customers,
    CASE
        WHEN SUM(total_amount) = 0 THEN 0
        ELSE SUM(total_amount * discount_pct) / SUM(total_amount)
    END                                                          AS weighted_avg_discount
FROM fact_transactions
WHERE transaction_date NOT IN (
    SELECT DISTINCT sale_date FROM daily_sales_agg
)
GROUP BY transaction_date, store_id, product_id"""


def agg_daily_sales() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM daily_sales_agg")
            already_loaded = cur.fetchone()[0]
        with conn.cursor() as cur:
            cur.execute(_INSERT_SQL)
            rows_affected = cur.rowcount

    if rows_affected == 0:
        if already_loaded == 0:
            raise ValueError(
                "daily_sales_agg: 0 rows inserted on first load. "
                "Check that populate_fact_transactions ran successfully."
            )
        logger.info("daily_sales_agg: no new sale dates to aggregate")
        return
    logger.info("daily_sales_agg: inserted %d rows", rows_affected)
