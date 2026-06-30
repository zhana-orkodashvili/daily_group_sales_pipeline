"""
Populate dim_store from raw_sales using SCD Type 2.

Tracked attribute: name
Natural key     : location
Surrogate key   : store_id (AUTO_INCREMENT, unique per version)

On every run:
  - New locations are inserted with valid_from = earliest transaction date
    (so historical fact rows can always join to a covering dimension record).
  - Locations whose name changed get their active row expired (valid_to = today,
    is_current = FALSE) and a new row inserted (valid_from = today).
  - Unchanged locations are skipped.
"""

import hashlib
import logging
from datetime import date

from faker import Faker

from utils import get_conn, execute_values, scd2_changes, earliest_raw_sales_date

logger = logging.getLogger(__name__)


def _stable_store_name(location: str) -> str:
    """Return a reproducible fake company name for *location*."""
    seed = int(hashlib.md5(f"store-{location}".encode()).hexdigest(), 16) % (10 ** 9)
    fake = Faker()
    fake.seed_instance(seed)
    return fake.company()


def populate_dim_store() -> None:
    today = date.today().isoformat()

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT TRIM(store_location) AS location
            FROM raw_sales
            WHERE store_location IS NOT NULL
              AND TRIM(store_location) <> ''
            """
        )
        incoming_locations = [row[0] for row in cur.fetchall()]

        if not incoming_locations:
            raise ValueError(
                "raw_sales contains no store locations. "
                "Verify that load_raw_data succeeded and the StoreLocation column is populated."
            )

        initial_valid_from = earliest_raw_sales_date(cur, fallback=today)

        cur.execute("SELECT location, name FROM dim_store WHERE is_current = TRUE")
        existing = {r[0]: r[1] for r in cur.fetchall()}

        incoming = {loc: _stable_store_name(loc) for loc in incoming_locations}
        new_locs, changed_locs = scd2_changes(incoming, existing)

        for loc in changed_locs:
            cur.execute(
                "UPDATE dim_store SET valid_to = %s, is_current = FALSE "
                "WHERE location = %s AND is_current = TRUE",
                (today, loc),
            )

        new_rows     = [(loc, initial_valid_from, incoming[loc]) for loc in new_locs]
        changed_rows = [(loc, today,               incoming[loc]) for loc in changed_locs]
        to_insert = new_rows + changed_rows

        if to_insert:
            execute_values(
                cur,
                "INSERT INTO dim_store (location, valid_from, name, is_current) VALUES %s",
                [(loc, vf, nm, True) for loc, vf, nm in to_insert],
            )

    logger.info(
        "dim_store: %d inserted, %d versions expired",
        len(to_insert),
        len(changed_locs),
    )
