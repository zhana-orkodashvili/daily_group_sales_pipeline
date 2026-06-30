"""
Manual task runner — dev/debug tool only, not used by the pipeline.

The pipeline runs tasks via Airflow. Use this script to invoke a single task
from the command line without triggering a full DAG run.

Usage (from the project root, with pixi environment active):

    pixi run python run_task.py download
    pixi run python run_task.py validate /data/Retail_Transaction_Dataset.csv
    pixi run python run_task.py load     /data/Retail_Transaction_Dataset.csv
    pixi run python run_task.py dim_store
    pixi run python run_task.py dim_category
    pixi run python run_task.py dim_product
    pixi run python run_task.py fact_transactions
    pixi run python run_task.py daily_sales_agg
    pixi run python run_task.py lfl
    pixi run python run_task.py abc

Or inside the scheduler container:

    docker compose exec airflow-scheduler \\
        /bin/bash /app/activate.sh python /app/run_task.py <task_name>
"""

import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

# Zero-argument tasks: name → (module, function)
_TASKS: dict[str, tuple[str, str]] = {
    "dim_store":         ("jobs.silver.dim_store",         "populate_dim_store"),
    "dim_category":      ("jobs.silver.dim_category",      "populate_dim_category"),
    "dim_product":       ("jobs.silver.dim_product",       "populate_dim_product"),
    "fact_transactions": ("jobs.silver.fact_transactions", "populate_fact_transactions"),
    "daily_sales_agg":   ("jobs.gold.agg_daily_sales",    "agg_daily_sales"),
    "lfl":               ("jobs.gold.calc_lfl",                 "calc_lfl"),
    "abc":               ("jobs.gold.calc_abc",                 "calc_abc"),
}


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2

    task_name, *args = argv

    if task_name == "download":
        from jobs.bronze.download import download_dataset
        from configs.retail_sales import RETAIL_SALES
        print(download_dataset(RETAIL_SALES))
        return 0

    if task_name in ("validate", "load"):
        if not args:
            print(f"{task_name} requires a <csv_path> argument", file=sys.stderr)
            return 2
        from configs.retail_sales import RETAIL_SALES
        if task_name == "validate":
            from jobs.bronze import run_validate
            run_validate(args[0], RETAIL_SALES)
        else:
            from jobs.bronze import run_load
            run_load(args[0], RETAIL_SALES)
        return 0

    if task_name in _TASKS:
        mod_path, fn_name = _TASKS[task_name]
        mod = __import__(mod_path, fromlist=[fn_name])
        getattr(mod, fn_name)()
        return 0

    valid = ["download", "validate <csv_path>", "load <csv_path>"] + sorted(_TASKS)
    print(f"Unknown task: {task_name!r}", file=sys.stderr)
    print(f"Valid tasks: {', '.join(valid)}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
