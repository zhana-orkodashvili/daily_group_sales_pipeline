"""
Sales Data Pipeline DAG
=======================

Schedule : daily at midnight Tbilisi time (Asia/Tbilisi, UTC+4)

Task graph
----------

    ┌─ bronze ──────────────────────┐
    │  download → validate → load   │
    └───────────────────────────────┘
                    │
    ┌─ silver ──────────────────────────────────────────────────┐
    │  dim_store ──┐                                            │
    │              ├──► fact_transactions                       │
    │  dim_category → dim_product ──┘                          │
    └───────────────────────────────────────────────────────────┘
                    │
    ┌─ gold ────────────────────────┐
    │  agg_daily_sales ──► abc     │
    │  lfl                          │
    └───────────────────────────────┘
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)


def _on_failure(context: dict) -> None:
    ti = context["task_instance"]
    logger.error(
        "Task failed | dag=%s | task=%s | run=%s | try=%s",
        ti.dag_id, ti.task_id, ti.run_id, ti.try_number,
    )


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(seconds=60),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="daily_sales_pipeline",
    description="Daily sales ingestion, dimension population, LFL and ABC analysis",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Tbilisi"),
    catchup=False,
    default_args=default_args,
    tags=["sales", "etl"],
)
def daily_sales_pipeline():

    # ── Bronze ────────────────────────────────────────────────────────────────

    with TaskGroup("bronze"):

        @task
        def download() -> str:
            from jobs.bronze.download import download_dataset
            from configs.retail_sales import RETAIL_SALES
            return download_dataset(RETAIL_SALES)

        @task
        def validate(csv_path: str) -> None:
            from jobs.bronze import run_validate
            from configs.retail_sales import RETAIL_SALES
            run_validate(csv_path, RETAIL_SALES)

        @task
        def load(csv_path: str) -> None:
            from jobs.bronze import run_load
            from configs.retail_sales import RETAIL_SALES
            run_load(csv_path, RETAIL_SALES)

        csv_path = download()
        validated = validate(csv_path)
        loaded = load(csv_path)
        validated >> loaded

    # ── Silver ────────────────────────────────────────────────────────────────

    with TaskGroup("silver"):

        @task
        def dim_store() -> None:
            from jobs.silver.dim_store import populate_dim_store
            populate_dim_store()

        @task
        def dim_category() -> None:
            from jobs.silver.dim_category import populate_dim_category
            populate_dim_category()

        @task
        def dim_product() -> None:
            from jobs.silver.dim_product import populate_dim_product
            populate_dim_product()

        @task
        def fact_transactions() -> None:
            from jobs.silver.fact_transactions import populate_fact_transactions
            populate_fact_transactions()

        store = dim_store()
        category = dim_category()
        product = dim_product()
        transactions = fact_transactions()

        category >> product
        [store, product] >> transactions

    # ── Gold ──────────────────────────────────────────────────────────────────

    with TaskGroup("gold"):

        @task
        def agg_daily_sales() -> None:
            from jobs.gold.agg_daily_sales import agg_daily_sales
            agg_daily_sales()

        @task
        def lfl() -> None:
            from jobs.gold.calc_lfl import calc_lfl
            calc_lfl()

        @task
        def abc() -> None:
            from jobs.gold.calc_abc import calc_abc
            calc_abc()

        daily = agg_daily_sales()
        lfl_task = lfl()
        abc_task = abc()

        daily >> abc_task

    # ── Cross-layer dependencies ──────────────────────────────────────────────

    loaded >> [store, category]
    transactions >> [daily, lfl_task]


daily_sales_pipeline()
