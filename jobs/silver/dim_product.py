"""
Populate dim_product from raw_sales using SCD Type 2.

Tracked attributes: name, category_id
Natural key       : product_code
Surrogate key     : product_id (AUTO_INCREMENT, unique per version)

abc_quantity and abc_amount are NOT tracked by SCD2 — they are Type 1
(overwritten in place on the is_current row by calc_abc).

On every run:
  - New products are inserted with valid_from = earliest transaction date.
  - Products whose name or category_id changed get their active row expired
    and a new row inserted.
  - Unchanged products are skipped.
"""

import hashlib
import logging
from datetime import date

from faker import Faker

from utils import get_conn, execute_values, scd2_changes, earliest_raw_sales_date

logger = logging.getLogger(__name__)


def _stable_product_name(product_code: str) -> str:
    """Return a reproducible fake product name for *product_code*."""
    seed = int(hashlib.md5(f"product-{product_code}".encode()).hexdigest(), 16) % (10 ** 9)
    fake = Faker()
    fake.seed_instance(seed)
    return fake.catch_phrase()


def populate_dim_product() -> None:
    today = date.today().isoformat()

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                TRIM(r.product_id) AS product_code,
                c.category_id,
                MIN(r.transaction_date) AS earliest_txn
            FROM raw_sales r
            JOIN dim_category c ON TRIM(r.category) = c.name
            WHERE r.product_id IS NOT NULL
              AND TRIM(r.product_id) <> ''
              AND r.transaction_date IS NOT NULL
            GROUP BY TRIM(r.product_id), c.category_id
            """
        )
        rows = cur.fetchall()

        # one category per product: earliest transaction date wins,
        # category_id as tiebreaker for same-date ties
        _best: dict[str, tuple] = {}
        for code, cat_id, earliest in rows:
            prev = _best.get(code)
            if prev is None or earliest < prev[1] or (earliest == prev[1] and cat_id < prev[0]):
                _best[code] = (cat_id, earliest)
        source_rows = [(code, cat_id) for code, (cat_id, _) in _best.items()]

        if not source_rows:
            raise ValueError(
                "raw_sales contains no product codes after joining dim_category. "
                "Verify that populate_dim_category ran successfully."
            )

        initial_valid_from = earliest_raw_sales_date(cur, fallback=today)

        cur.execute(
            "SELECT product_code, name, category_id FROM dim_product WHERE is_current = TRUE"
        )
        existing = {r[0]: (r[1], r[2]) for r in cur.fetchall()}

        incoming = {
            code: (_stable_product_name(code), cat_id)
            for code, cat_id in source_rows
        }
        new_codes, changed_codes = scd2_changes(incoming, existing)

        for code in changed_codes:
            cur.execute(
                "UPDATE dim_product SET valid_to = %s, is_current = FALSE "
                "WHERE product_code = %s AND is_current = TRUE",
                (today, code),
            )

        new_rows     = [(code, initial_valid_from, *incoming[code]) for code in new_codes]
        changed_rows = [(code, today,               *incoming[code]) for code in changed_codes]
        to_insert = new_rows + changed_rows

        if to_insert:
            execute_values(
                cur,
                "INSERT INTO dim_product "
                "(product_code, valid_from, name, category_id, is_current) VALUES %s",
                [(code, vf, nm, cat_id, True) for code, vf, nm, cat_id in to_insert],
            )

    logger.info(
        "dim_product: %d inserted, %d versions expired",
        len(to_insert),
        len(changed_codes),
    )
