"""PyMySQL utilities: connection management, batch insert, and SCD2 diff."""

import os
import logging
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import pymysql
import pymysql.cursors

logger = logging.getLogger(__name__)


def _conn_params() -> dict[str, Any]:
    return dict(
        host=os.environ.get("SALES_DB_HOST", "doris-fe"),
        port=int(os.environ.get("SALES_DB_PORT", "9030")),
        database=os.environ.get("SALES_DB_NAME", "sales_db"),
        user=os.environ.get("SALES_DB_USER", "root"),
        password=os.environ.get("SALES_DB_PASSWORD", ""),
        charset="utf8mb4",
    )


@contextmanager
def get_conn() -> Generator[pymysql.connections.Connection, None, None]:
    """Yield a PyMySQL connection; commit on success, rollback on error."""
    conn = pymysql.connect(**_conn_params())
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def earliest_raw_sales_date(cur: pymysql.cursors.Cursor, fallback: str) -> str:
    """Return the earliest transaction date in raw_sales, or *fallback* if none."""
    cur.execute(
        "SELECT MIN(DATE(transaction_date)) FROM raw_sales "
        "WHERE transaction_date IS NOT NULL"
    )
    row = cur.fetchone()
    return str(row[0]) if row and row[0] else fallback


def scd2_changes(
    incoming: dict[str, Any],
    existing: dict[str, Any],
) -> tuple[list[str], list[str]]:
    """Return (new_keys, changed_keys) for SCD2 upsert logic.

    Works with any comparable value — a plain string for dim_store (tracks
    name), or a tuple for dim_product (tracks name + category_id).
    """
    new = [k for k in incoming if k not in existing]
    changed = [k for k in incoming if k in existing and existing[k] != incoming[k]]
    return new, changed


def execute_values(
    cur: pymysql.cursors.Cursor,
    sql_template: str,
    values: list[tuple[Any, ...]],
    page_size: int = 1000,
) -> None:
    """Batch insert helper — drop-in replacement for psycopg2.extras.execute_values.

    sql_template must contain exactly one bare %s where the VALUES block goes:
        "INSERT INTO t (a, b) VALUES %s"
    """
    for i in range(0, len(values), page_size):
        batch = values[i : i + page_size]
        if not batch:
            continue
        n_cols = len(batch[0])
        row_ph = "(" + ", ".join(["%s"] * n_cols) + ")"
        placeholders = ", ".join([row_ph] * len(batch))
        sql = sql_template.replace("%s", placeholders, 1)
        cur.execute(sql, [v for row in batch for v in row])
