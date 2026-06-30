"""
Populate dim_category from raw_sales (Type 1 — no history tracked).

Natural key  : name
Surrogate key: category_id (AUTO_INCREMENT)

Only names not already present are inserted. 
"""

import logging

from utils import get_conn, execute_values

logger = logging.getLogger(__name__)


def populate_dim_category() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT TRIM(category) AS name
                FROM raw_sales
                WHERE category IS NOT NULL
                  AND TRIM(category) <> ''
                """
            )
            incoming = {row[0] for row in cur.fetchall()}

        if not incoming:
            raise ValueError(
                "raw_sales contains no categories. "
                "Verify that load_raw_data succeeded and the ProductCategory column is populated."
            )

        with conn.cursor() as cur:
            cur.execute("SELECT name FROM dim_category")
            existing = {row[0] for row in cur.fetchall()}

        new_names = incoming - existing

        if new_names:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    "INSERT INTO dim_category (name) VALUES %s",
                    [(name,) for name in new_names],
                )

    logger.info(
        "dim_category: %d new categories inserted, %d already present",
        len(new_names),
        len(incoming) - len(new_names),
    )
