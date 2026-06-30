"""
Calculate Like-For-Like (LFL) status for every store and month.

Joins fact_transactions to dim_store to group by location (natural key) so
that SCD2 version changes to a store do not split its history across surrogate
keys. The current store_id (is_current = TRUE) is resolved at the end for storage.

Definition
----------
A store is LFL for (year Y, month M) when:
  - It traded in month M of year Y-1 (store existed in both years).
  - days_curr >= days_prev, where:
      · days_curr = distinct sale days in month M of year Y
                    (partial count if M is the current ongoing month)
      · days_prev = distinct sale days in the full month M of year Y-1

days_curr / days_prev are stored alongside the status for downstream analysis.
"Current year" is the most recent year present in fact_transactions.
"""

import logging

from utils import get_conn

logger = logging.getLogger(__name__)

_LFL_SQL = """WITH
-- 1. Most-recent year in the dataset
meta AS (
    SELECT YEAR(MAX(transaction_date)) AS cur_yr
    FROM fact_transactions
),

-- 2. Distinct sale days per store location per (year, month).
--    Join to dim_store to get the natural key (location) so that SCD2
--    version changes do not split a store's history across surrogate keys.
daily_counts AS (
    SELECT
        ds.location,
        YEAR(f.transaction_date)                 AS yr,
        MONTH(f.transaction_date)                AS mo,
        COUNT(DISTINCT DATE(f.transaction_date)) AS days_with_sales
    FROM fact_transactions f
    JOIN dim_store ds ON f.store_id = ds.store_id
    GROUP BY ds.location, yr, mo
),

-- 3. Current-year rows (may include a partial ongoing month)
curr AS (
    SELECT dc.location, dc.yr, dc.mo, dc.days_with_sales
    FROM daily_counts dc
    CROSS JOIN meta
    WHERE dc.yr = meta.cur_yr
),

-- 4. Previous-year full-month rows
prev AS (
    SELECT dc.location, dc.mo, dc.days_with_sales
    FROM daily_counts dc
    CROSS JOIN meta
    WHERE dc.yr = meta.cur_yr - 1
),

-- 5. LFL: only store-months that also appear in the previous year.
--    Current sale days must match or exceed the previous year's full month.
lfl_status AS (
    SELECT
        curr.yr       AS year,
        curr.mo       AS month,
        curr.location,
        CASE
            WHEN curr.days_with_sales >= prev.days_with_sales THEN 'yes'
            ELSE 'no'
        END           AS status,
        curr.days_with_sales AS days_curr,
        prev.days_with_sales AS days_prev
    FROM curr
    JOIN prev ON curr.location = prev.location AND curr.mo = prev.mo
)

INSERT INTO store_lfl (year, month, store_id, status, days_curr, days_prev)
SELECT lfl.year, lfl.month, ds.store_id, lfl.status, lfl.days_curr, lfl.days_prev
FROM lfl_status lfl
JOIN dim_store ds ON lfl.location = ds.location AND ds.is_current = TRUE"""


def calc_lfl() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE store_lfl")
        with conn.cursor() as cur:
            cur.execute(_LFL_SQL)
            rows_affected = cur.rowcount

    logger.info("store_lfl: inserted %d rows", rows_affected)
