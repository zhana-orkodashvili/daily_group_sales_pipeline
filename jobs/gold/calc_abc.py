"""
ABC analysis for products.

Two independent rankings are computed from daily_sales_agg:

  abc_quantity  – ranked by total units sold (SUM of total_quantity).
  abc_amount    – ranked by total revenue   (SUM of total_revenue).

Classification thresholds (cumulative % before the current product):
  A  – cumulative_pct < 50 %
  B  – cumulative_pct < 70 %
  C  – cumulative_pct >= 70 %

Results are written back to dim_product.abc_quantity / dim_product.abc_amount.

Because dim_product uses SCD Type 2, the same logical product can have multiple
surrogate product_ids (one per version).  Sales are aggregated across ALL versions
(via JOIN to dim_product) so that the ABC classification reflects the full history,
and the result is written only to the is_current = TRUE row.
"""

import logging

from utils import get_conn

logger = logging.getLogger(__name__)

_ABC_SQL = """WITH
-- 1. Aggregate sales by natural product key across all SCD2 versions
totals AS (
    SELECT
        dp.product_code,
        SUM(f.total_quantity) AS total_qty,
        SUM(f.total_revenue)  AS total_amt
    FROM daily_sales_agg f
    JOIN dim_product dp ON f.product_id = dp.product_id
    GROUP BY dp.product_code
),

-- 2. Cumulative share *before* each product, computed once per metric
cumulative AS (
    SELECT
        product_code,
        COALESCE(
            SUM(total_qty) OVER (ORDER BY total_qty DESC
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
            0
        )                          AS qty_before,
        SUM(total_qty) OVER ()     AS qty_grand_total,
        COALESCE(
            SUM(total_amt) OVER (ORDER BY total_amt DESC
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
            0
        )                          AS amt_before,
        SUM(total_amt) OVER ()     AS amt_grand_total
    FROM totals
),

-- 3. Classify using cumulative percentage thresholds (A < 50 %, B < 70 %, else C)
abc AS (
    SELECT
        product_code,
        CASE
            WHEN qty_grand_total = 0                               THEN 'C'
            WHEN qty_before * 100.0 / qty_grand_total < 50          THEN 'A'
            WHEN qty_before * 100.0 / qty_grand_total < 70          THEN 'B'
            ELSE 'C'
        END AS abc_quantity,
        CASE
            WHEN amt_grand_total = 0                                THEN 'C'
            WHEN amt_before * 100.0 / amt_grand_total < 50          THEN 'A'
            WHEN amt_before * 100.0 / amt_grand_total < 70          THEN 'B'
            ELSE 'C'
        END AS abc_amount
    FROM cumulative
)

SELECT product_code, abc_quantity, abc_amount
FROM abc"""


def calc_abc() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(_ABC_SQL)
            rows = cur.fetchall()

        if not rows:
            logger.info("daily_sales_agg is empty – skipping ABC")
            return

        with conn.cursor() as cur:
            for product_code, abc_qty, abc_amt in rows:
                cur.execute(
                    "UPDATE dim_product "
                    "SET abc_quantity = %s, abc_amount = %s "
                    "WHERE product_code = %s AND is_current = TRUE",
                    (abc_qty, abc_amt, product_code),
                )

    logger.info("dim_product: ABC updated for %d products", len(rows))
