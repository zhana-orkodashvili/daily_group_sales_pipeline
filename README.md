# Sales Pipeline

A daily batch pipeline that downloads a retail transactions dataset from Kaggle,
loads it into **Apache Doris**, and builds a layered data warehouse orchestrated
by **Apache Airflow**:

- **Bronze** — raw transactions loaded as-is from CSV (`raw_sales`)
- **Silver** — dimensions (SCD Type 2) and a cleaned transaction-grain fact table (`fact_transactions`)
- **Gold** — daily aggregates (`daily_sales_agg`), LFL analysis (`store_lfl`), and ABC classification

---

## Contents

- [Stack](#stack)
- [Data Source](#data-source)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Data Model](#data-model)
- [Business Logic](#business-logic)
- [Task Graph](#task-graph)
- [Deployment](#deployment)
- [Monitoring](#monitoring)
- [Dev Workflow](#dev-workflow)
- [Testing](#testing)
- [Environment Variables](#environment-variables)
- [Production Considerations](#production-considerations)

---

## Stack

| Layer | Technology |
|---|---|
| Language | Python 3.13 |
| Package management | [pixi](https://prefix.dev/) (conda-forge + PyPI) |
| Orchestration | Apache Airflow 3 (LocalExecutor, TaskFlow API) |
| Data warehouse | Apache Doris 4.1.2 (single FE + single BE) |
| Airflow metadata DB | PostgreSQL 15 |
| Monitoring | Prometheus 2.52 + Grafana 11 |
| Local dev | Docker Compose |

**UIs:**

| Interface | URL | Credentials |
|---|---|---|
| Airflow | `http://localhost:8080` | `admin` / `admin` (configurable via `.env`) |
| Grafana | `http://localhost:3000` | `admin` / `admin` (configurable via `GRAFANA_PASSWORD` in `.env`) |
| Doris HTTP API | `http://localhost:8030` | — |
| Doris MySQL | `localhost:9030` | user `root`, no password |
| Prometheus | `http://localhost:9090` | — |

---

## Data Source

**Kaggle dataset:** [fahadrehman07/retail-transaction-dataset](https://www.kaggle.com/datasets/fahadrehman07/retail-transaction-dataset)

~100,000 retail transactions. Raw CSV columns:

| CSV column | Loaded as |
|---|---|
| `CustomerID` | `customer_id` |
| `ProductID` | `product_id` |
| `Quantity` | `quantity` |
| `Price` | `unit_price` |
| `TransactionDate` | `transaction_date` |
| `PaymentMethod` | `payment_method` |
| `StoreLocation` | `store_location` |
| `ProductCategory` | `category` |
| `DiscountApplied(%)` | `discount_pct` (divided by 100, stored as fraction) |
| `TotalAmount` | `total_amount` |
| _(pipeline-stamped)_ | `datasource` — identifies the originating dataset config |

The raw CSV is never committed to Git (see `.gitignore`).

### Known data quality issue: ProductID is not a true product key

The dataset is synthetically generated. `ProductID` (e.g. `A`, `B`, `C`) was not
designed as a proper product catalog key — the generator assigned `ProductCategory`
independently per transaction row, so the same `ProductID` frequently appears
under multiple categories across the dataset (e.g. `A` may be tagged
`Electronics` in one row and `Clothing` in another).

**How the pipeline handles it:**

`dim_product` assigns each product code the category from its **earliest
transaction date**. The rule is deterministic and repeatable: given the same
source data, every pipeline run produces the same category assignment. The
tiebreaker for same-date ties is the lower `category_id`.

This means `dim_product` holds one canonical category per product regardless of
how many different categories appear in `raw_sales`. If new source data ever
arrives with an earlier transaction date that carries a different category, the
SCD Type 2 logic will detect the change, expire the existing row, and insert a
new version — correctly preserving the history.

**What this is not:** SCD2 is not used to track every category seen in the raw
data; it tracks genuine attribute changes over time as new data is ingested. The
multi-category noise in the synthetic source is resolved at Silver ingestion time,
not accumulated as spurious version rows.

---

## Architecture

```
┌──────────────┐     ┌──────────────────────────────┐
│ postgres-    │     │         Airflow              │
│ airflow      │◄────│  webserver  │  scheduler     │
│ (metadata)   │     │  :8080      │  (runs jobs)   │
└──────────────┘     └──────────────────────────────┘
                                  │
                          Python imports
                          (TaskFlow API)
                                  │
                     ┌────────────▼────────────┐
                     │  jobs/                  │
                     │    bronze/  silver/     │
                     │    gold/                │
                     └────────────┬────────────┘
                                  │ pymysql
                          ┌───────▼──────┐
                          │  doris-fe    │
                          │  :8030/:9030 │
                          └───────┬──────┘
                                  │
                          ┌───────▼──────┐
                          │  doris-be    │
                          │  (storage)   │
                          └──────────────┘
```

### Key design decisions

**Apache Doris as the warehouse**
Doris is a MySQL-protocol-compatible OLAP database. It uses a Frontend (FE) as
the query planner/coordinator and one or more Backends (BE) for storage and
computation. For this project a single FE + single BE is sufficient.

**TaskFlow API**
Tasks are plain Python functions decorated with `@task`, grouped into
`TaskGroup`s by layer (bronze / silver / gold). They run directly in the
Airflow scheduler process, sharing its pixi environment. Jobs are baked into the
image at build time.

**pixi for dependency management**
All Python dependencies (Airflow, pandas, pymysql, Faker, requests) are declared
in `pyproject.toml` and pinned in `pixi.lock` for reproducible installs across
platforms (linux-64, linux-aarch64, osx-64, osx-arm64, win-64). The Docker build runs
`pixi install --frozen` and bakes the environment into the image via a shell
activation script — no pixi binary needed at runtime.

**SCD Type 2 on dimensions**
`dim_store` and `dim_product` use Slowly Changing Dimension Type 2: when a
tracked attribute changes, the active row is expired and a new row is inserted.
New members on initial load get `valid_from = MIN(transaction_date)` so
historical fact rows always find a covering dimension version. `dim_category` is
Type 1 (overwrite). `abc_quantity`/`abc_amount` are also Type 1 — written in
place on the `is_current = TRUE` row.

**Medallion layers**
- **Bronze** — `raw_sales`: raw CSV data, loaded incrementally via a
  high-water mark on `transaction_date` (rows already loaded are never
  re-inserted or truncated)
- **Silver** — conformed dimensions (`dim_*`) and `fact_transactions`: surrogate
  keys resolved, SCD2 applied
- **Gold** — `daily_sales_agg` (incremental — skips `sale_date`s already
  aggregated) and `store_lfl` (full rebuild each run): business aggregates and
  classifications, read only from Silver tables

**Multi-dataset scalability**
Each dataset is described by a `DatasetConfig` instance (in `configs/`), which
declares the column map, required columns, DB target, transform hooks, and
validators. Adding a second dataset means creating one new config file and
wiring new DAG tasks — no changes to the generic pipeline code.

**Doris storage mode: integrated (coupled)**
The BE node owns the data on its local PersistentVolume. Doris 3.0+ also offers
decoupled mode (data in S3/HDFS, stateless BEs), which is the right choice for
production workloads with unpredictable query load or data beyond a single node.

---

## Project Structure

```
.
├── Dockerfile                  # Single image: Airflow + ETL tasks (pixi build)
├── docker-compose.yml          # Local dev: Airflow + PostgreSQL + Doris
├── .env.example                # Credential template — copy to .env and fill in
├── conf/
│   ├── doris-fe.conf           # Doris FE config for docker-compose
│   ├── doris-be.conf           # Doris BE config for docker-compose
│   ├── prometheus.yml          # Prometheus scrape config (Doris FE + BE metrics every 15 s)
│   └── grafana/
│       └── provisioning/
│           └── datasources/
│               └── prometheus.yml  # Grafana auto-provisioned Prometheus datasource
├── pyproject.toml              # Python deps + pixi workspace + pytest config
├── pixi.lock                   # Pinned dependency lock file
├── run_task.py                 # Manual task runner for dev/debug
│
├── sql/
│   ├── init_tables.sql         # Schema: Bronze → Silver → Gold
│   └── init_doris.sh           # One-shot init: wait for BE alive → create DB + schema
│
├── dags/
│   └── sales_pipeline_dag.py   # Airflow DAG — TaskGroups per layer
│
├── configs/
│   ├── __init__.py             # DatasetConfig dataclass
│   └── retail_sales.py         # Config instance for the Kaggle retail dataset
│
├── utils/
│   ├── db_utils.py             # pymysql connection, execute_values, scd2_changes
│   └── validation.py           # Generic data quality check primitives
│
├── jobs/
│   ├── bronze/                 # Ingest: download, extract, transform, validate, load
│   │   ├── __init__.py         # run_validate(csv_path, config), run_load(csv_path, config)
│   │   ├── download.py
│   │   ├── extract.py
│   │   ├── transform.py
│   │   ├── validate.py
│   │   └── load.py
│   ├── silver/                 # Dimensions (SCD2) + transaction fact
│   │   ├── dim_store.py
│   │   ├── dim_category.py
│   │   ├── dim_product.py
│   │   └── fact_transactions.py
│   └── gold/                   # Aggregations and analysis
│       ├── agg_daily_sales.py
│       ├── calc_lfl.py
│       └── calc_abc.py
│
└── tests/
    ├── test_raw_loader.py      # Column remapping, schema validation, all QA checks
    ├── test_scd2.py            # scd2_changes() — all-new, changed, unchanged, removed
    ├── test_stable_names.py    # Faker determinism — same key always same name
    └── test_transform.py       # Bronze transform: discount ÷100, date parsing, numeric coercion
```

---

## Data Model

### Table details

**Bronze**

| Column | Type | Notes |
|---|---|---|
| `id` | `BIGINT AUTO_INCREMENT` | `DUPLICATE KEY` |
| `transaction_date` | `DATETIME` | |
| `customer_id` | `VARCHAR(100)` | |
| `product_id` | `VARCHAR(100)` | |
| `category` | `VARCHAR(100)` | |
| `store_location` | `VARCHAR(200)` | |
| `quantity` | `DECIMAL(12,4)` | |
| `unit_price` | `DECIMAL(12,4)` | |
| `discount_pct` | `DECIMAL(7,6)` | fractional: `0.10` = 10% |
| `total_amount` | `DECIMAL(14,4)` | |
| `payment_method` | `VARCHAR(100)` | |
| `datasource` | `VARCHAR(100)` | identifies the originating dataset config |
| `loaded_at` | `DATETIME` | default `CURRENT_TIMESTAMP` |

`raw_sales` — incremental load (INSERT only rows with `transaction_date` > `MAX(transaction_date)` already loaded).

**Silver**

| Table | Key model | Tracked attrs |
|---|---|---|
| `dim_store` | `UNIQUE KEY(location, valid_from)` — SCD2 | `name` |
| `dim_category` | `UNIQUE KEY(name)` — Type 1 | — |
| `dim_product` | `UNIQUE KEY(product_code, valid_from)` — SCD2 | `name`, `category_id` (`abc_quantity`/`abc_amount` are Type 1, updated in place) |
| `fact_transactions` | `DUPLICATE KEY(transaction_date, store_id, product_id)` | — |

**Gold**

| Table | Key model |
|---|---|
| `daily_sales_agg` | `UNIQUE KEY(sale_date, store_id, product_id)` |
| `store_lfl` | `UNIQUE KEY(year, month, store_id)` |

---

## Business Logic

### LFL (Like-For-Like)

A store qualifies as LFL for `(year Y, month M)` when it recorded sales in that
month in both year Y and year Y-1, and `days_curr >= days_prev`. Implemented via
CTEs in `jobs/gold/calc_lfl.py`, inserted into `store_lfl`.

**Known data quality issue: `store_location` is unique per transaction, so
`store_lfl` ends up empty.** All 100,000 rows have 100,000 distinct
`StoreLocation` values, i.e. every transaction is its own "store."
`dim_store` uses this raw address as the store's natural key, so
`calc_lfl`'s join — which requires the *same* `location` to have sales in
both year Y and year Y-1 — never finds a match. The practical result is
`store_lfl` is loaded with **zero rows**, not a spread of yes/no statuses.
This isn't a pipeline bug; it's the source data lacking any real notion of a
recurring store.

### ABC Analysis

Products ranked on `SUM(total_quantity)` and `SUM(total_revenue)` independently.
Cumulative percentage thresholds: A < 50 %, B < 70 %, C ≥ 70 %. The SQL (with window
functions) is embedded in `jobs/gold/calc_abc.py`; it aggregates across all SCD Type 2
versions of a product via a join to `dim_product`, then writes back to
`dim_product.abc_quantity` / `abc_amount` on the `is_current = TRUE` row.

### Store and Product Names

Generated deterministically with **Faker** — the natural key is hashed with MD5
to produce a fixed integer seed, so the same location or product code always gets
the same name across DAG runs.

### Aggregation Fact Table

Grouped by `(sale_date, store_id, product_id)`:

| Column | Formula |
|---|---|
| `total_revenue` | `SUM(total_amount)` |
| `total_quantity` | `SUM(quantity)` |
| `total_transactions` | `COUNT(*)` |
| `unique_customers` | `COUNT(DISTINCT customer_id)` |
| `weighted_avg_discount` | `SUM(total_amount × discount_pct) / SUM(total_amount)` |

---

## Task Graph

```
┌─ bronze ──────────────────────────┐
│  download → validate → load       │   ← Kaggle API → validate → raw_sales
└───────────────────┬───────────────┘
                    │
┌─ silver ──────────┼───────────────────────────────────────────────┐
│                   │                                               │
│  dim_store ───────┤                                               │
│                   ├──► fact_transactions                          │
│  dim_category ──► dim_product ────┘                               │
└───────────────────┬───────────────────────────────────────────────┘
                    │
        ┌───────────┴───────────┐
        │                       │
┌─ gold ┼───────────────┐       │
│       │               │       │
│  agg_daily_sales      │  lfl  │
│       │               │       │
│  abc ◄┘               │       │
└───────────────────────┴───────┘
```

- `agg_daily_sales` and `lfl` run in parallel after `fact_transactions`.
- `abc` runs after `agg_daily_sales` (reads `daily_sales_agg`).

Schedule: **`0 0 * * *`** (midnight Tbilisi time, `Asia/Tbilisi`, daily). All tasks are idempotent.

---

## Deployment

### Docker Compose

**What runs:** Full stack — Airflow (webserver + scheduler) + Apache Doris (FE + BE) + PostgreSQL as the Airflow metadata DB.

#### Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- A [Kaggle API token](https://www.kaggle.com/settings) (Settings → API → Create New Token)
- Python 3.x available locally (for key generation only — not needed inside containers)

#### Steps

**1. Create your `.env` file**

```bash
cp .env.example .env
```

**2. Fill in Kaggle credentials**

Open `.env` and set:

```
KAGGLE_USERNAME=your_kaggle_username
KAGGLE_KEY=your_kaggle_api_key
```

Get these from [kaggle.com](https://www.kaggle.com/settings) → Settings → API → Create New Token. The downloaded `kaggle.json` contains both values.

**3. Generate Airflow security keys**

These must be set before starting — Airflow will fail without them.

Generate a Fernet key (used to encrypt connection passwords stored in the Airflow DB):

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Generate a webserver secret key (used to sign session cookies):

```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

Generate a JWT secret (shared by the webserver, scheduler, and dag-processor to
authenticate calls to the internal Execution API — must be identical across all
three, or task execution fails with auth errors):

```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

Add all three to `.env`:

```
AIRFLOW__CORE__FERNET_KEY=<output of first command>
AIRFLOW__WEBSERVER__SECRET_KEY=<output of second command>
AIRFLOW__API_AUTH__JWT_SECRET=<output of third command>
```

> Each key must be unique per deployment. Never reuse or commit these values.

**4. (Linux only) Set the Airflow UID**

On Linux, Airflow needs to know the host user UID so it can write to mounted log volumes without permission errors:

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

Skip this step on macOS and Windows.

**5. Build the image**

```bash
docker compose build
```

This installs all Python dependencies via `pixi install --frozen` and bakes them into the image. Subsequent builds are fast if `pixi.lock` hasn't changed.

**6. Initialise the Airflow database (first run only)**

```bash
docker compose up airflow-init
```

This runs `airflow db migrate` and creates the admin user defined in `.env`. Wait for:

```
Airflow initialised.
```

Then `Ctrl-C`. You only need to repeat this if you wipe the `postgres_airflow_data` volume.

**7. Start all services**

```bash
docker compose up -d
```

| Service | Port | Purpose |
|---|---|---|
| `postgres-airflow` | — | Airflow metadata DB |
| `doris-fe` | 8030 (HTTP), 9030 (MySQL) | Doris Frontend — query planner |
| `doris-be` | — | Doris Backend — storage and compute |
| `doris-init` | — | One-shot: registers BE with FE + creates DB schema |
| `airflow-webserver` | 8080 | Airflow UI |
| `airflow-scheduler` | — | Runs DAG tasks via LocalExecutor |
| `prometheus` | 9090 | Scrapes Doris FE + BE metrics every 15 s |
| `grafana` | 3000 | Dashboards — Prometheus datasource auto-provisioned |

Check all services are healthy:

```bash
docker compose ps
```

All services except `doris-init` and `airflow-init` should show `running` or `healthy`. `doris-init` will show `exited (0)` once it has completed successfully.

**8. Open the Airflow UI**

```
http://localhost:8080
```

Login with the username and password from `.env` (`admin` / `admin` by default).

**9. Trigger a DAG run**

In the UI: enable the `daily_sales_pipeline` DAG (toggle on the left), then click **Trigger DAG** (▶ button on the right).

Or from the terminal:

```bash
docker compose exec airflow-scheduler \
  airflow dags trigger daily_sales_pipeline
```

The first run downloads ~30 MB from Kaggle. Monitor progress in the UI under **DAGs → daily_sales_pipeline → Graph**.

**10. Inspect results in Doris**

Connect via MySQL client (no password for the root user):

```bash
mysql -h 127.0.0.1 -P 9030 -u root
```

Or use any MySQL-compatible GUI (DBeaver, TablePlus): host `localhost`, port `9030`, user `root`, no password, database `sales_db`.

```sql
USE sales_db;

-- Row counts per table
SELECT 'raw_sales'            AS tbl, COUNT(*) AS rows FROM raw_sales
UNION ALL SELECT 'dim_store',         COUNT(*) FROM dim_store          WHERE is_current = TRUE
UNION ALL SELECT 'dim_category',      COUNT(*) FROM dim_category
UNION ALL SELECT 'dim_product',       COUNT(*) FROM dim_product        WHERE is_current = TRUE
UNION ALL SELECT 'fact_transactions', COUNT(*) FROM fact_transactions
UNION ALL SELECT 'daily_sales_agg',   COUNT(*) FROM daily_sales_agg
UNION ALL SELECT 'store_lfl',         COUNT(*) FROM store_lfl;

-- Sample Gold output
SELECT * FROM daily_sales_agg ORDER BY sale_date DESC LIMIT 10;
SELECT * FROM store_lfl WHERE status = 'yes' LIMIT 10;
SELECT product_code, abc_quantity, abc_amount FROM dim_product WHERE is_current = TRUE LIMIT 20;
```

**11. Tear down**

```bash
docker compose down        # stops containers, keeps volumes (data preserved)
docker compose down -v     # stops containers AND deletes volumes (data lost)
```

---

## Monitoring

The stack includes **Prometheus** (metrics collection) and **Grafana** (visualisation). Both start automatically with `docker compose up -d`.

### How it works

```
Doris FE (:8030) ──┐
                    ├──► Prometheus (:9090) ──► Grafana (:3000)
Doris BE (:8040) ──┘       scrapes every 15 s    queries on demand
```

**Prometheus** polls the Doris FE HTTP API at `doris-fe:8030` and the BE HTTP API at `doris-be:8040` every 15 seconds, storing the raw metric time-series. Configuration: `conf/prometheus.yml`.

**Grafana** connects to Prometheus as its default datasource (auto-provisioned from `conf/grafana/provisioning/datasources/prometheus.yml` — no manual setup needed). It provides the query and dashboard UI.

### Useful Doris metrics

Doris exposes hundreds of metrics via its HTTP `/metrics` endpoint. Key ones to watch:

| Metric | What it measures |
|---|---|
| `doris_fe_query_total` | Cumulative query count on the Frontend |
| `doris_fe_query_err` | Cumulative failed queries |
| `doris_fe_connection_total` | Active client connections |
| `doris_be_disk_capacity_bytes` | Raw disk capacity on the Backend |
| `doris_be_disk_used_capacity_bytes` | Disk space currently used |
| `doris_be_load_rows` | Rows ingested (increments with each pipeline load) |

### Opening Grafana

1. Navigate to `http://localhost:3000` — login `admin` / `admin` (or `GRAFANA_PASSWORD` from `.env`).
2. Go to **Explore** (compass icon) → datasource **Prometheus** is already selected.
3. Type a metric name (e.g. `doris_fe_query_total`) and click **Run query**.

To build a dashboard: **Dashboards → New → Add visualisation**, pick Prometheus, write a PromQL query, and save.

### Checking Prometheus directly

Open `http://localhost:9090` to use the built-in Prometheus expression browser — useful for verifying that scraping is working before building dashboards.

To confirm both targets are healthy: **Status → Targets**. Both `doris-fe` and `doris-be` should show `UP`.

---

## Dev Workflow

No devcontainer is used — everything runs directly on the host.

**Install dependencies (first time):**

```bash
# Install pixi: https://prefix.dev/
curl -fsSL https://pixi.sh/install.sh | bash

pixi install   # resolves deps from pixi.lock into .pixi/envs/default
```

**Run the full stack:**

```bash
cp .env.example .env   # fill in KAGGLE_USERNAME + KAGGLE_KEY
docker compose build
docker compose up airflow-init   # wait for "Airflow initialised.", then Ctrl-C
docker compose up -d
```

**Run a single task locally (without Airflow):**

```bash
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
```

---

## Testing

All unit tests cover pure-Python logic — no running database required.

```bash
pixi run test
```

| Test file | What it covers |
|---|---|
| `test_scd2.py` | `scd2_changes()` — all-new, changed, unchanged, removed, tuple values |
| `test_raw_loader.py` | column remapping, schema validation, all QA checks (see below) |
| `test_stable_names.py` | Faker name determinism — same key always produces the same name |
| `test_transform.py` | Bronze transform — discount ÷100, date parsing, numeric coercion |

### Data quality checks

Two phases per pipeline run — schema validation before transformation, quality
checks after (so types are normalised):

| Check | What triggers it | Action |
|---|---|---|
| Missing required columns | Any of `transaction_date`, `customer_id`, `product_id`, `quantity`, `unit_price`, `total_amount` absent after column mapping | Raises `ValueError` |
| High null rate | > 5 % null/unparseable in any required column | Raises `ValueError` |
| `store_location` missing | > 5 % null in the raw address column | Raises `ValueError` |
| Non-positive numerics | > 5 % of `quantity`, `unit_price`, or `total_amount` ≤ 0 | Raises `ValueError` |
| Discount out of range | > 5 % of `discount_pct` outside [0, 1] after normalisation | Raises `ValueError` |
| Cross-column consistency | > 5 % of rows where `total_amount` differs from `quantity × unit_price × (1 − discount_pct)` by more than 2 % | Raises `ValueError` |
| Fully identical rows | Any exact duplicate rows across all columns | Logs warning |

All validators are declared on the `DatasetConfig` instance — adding a new
dataset means declaring its own validator list, not touching shared pipeline code.

---

## Environment Variables

Copy `.env.example` to `.env` and fill in the required values. The file is gitignored.

**Required:**

| Variable | Description |
|---|---|
| `KAGGLE_USERNAME` | Kaggle account username |
| `KAGGLE_KEY` | Kaggle API key (from kaggle.com → Settings → API) |
| `AIRFLOW__CORE__FERNET_KEY` | Fernet key for encrypting Airflow connections — generate with `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | Secret key for Airflow webserver sessions — generate with `python -c "import secrets; print(secrets.token_hex(32))"` |
| `AIRFLOW__API_AUTH__JWT_SECRET` | Shared secret for internal Execution API auth between webserver/scheduler/dag-processor — generate with `python -c "import secrets; print(secrets.token_hex(32))"` |

**Optional (defaults shown):**

| Variable | Default | Description |
|---|---|---|
| `_AIRFLOW_WWW_USER_USERNAME` | `admin` | Airflow UI login username |
| `_AIRFLOW_WWW_USER_PASSWORD` | `admin` | Airflow UI login password |
| `AIRFLOW_UID` | `50000` | UID for Airflow file permissions inside Docker — on Linux hosts, set to `$(id -u)`; leave as default on Windows/Mac |
| `PIPELINE_DATA_DIR` | `/data` in Docker, `./data` when run directly via `pixi run` | Directory where the downloaded CSV is stored |

---

## Production Considerations

### Security
- **Secrets** — replace the gitignored `.env` file with a secrets manager (Vault, AWS Secrets Manager, or GCP Secret Manager). Rotate the Fernet key and webserver secret key on a schedule; never reuse them across environments.

### Infrastructure
- **Kubernetes** — replace Docker Compose with Kubernetes manifests (Deployments, StatefulSets, PVCs) for production; use `KubernetesExecutor` in Airflow to spawn each task in an isolated pod rather than sharing the scheduler process.
- **Doris sizing** — raise `replication_num` > 1 in `sql/init_tables.sql` and increase FE/BE memory limits. Run multiple BE nodes for fault tolerance and parallel query execution.
- **Storage** — the current deployment runs Doris in *integrated* mode: the BE node owns data on its local volume. Two paths for scaling: (a) *on-prem / hybrid* — switch to Doris's decoupled mode (Doris 3.0+) where data lives in an object store (MinIO or any S3-compatible store), making BEs stateless and allowing storage to scale independently of compute with no pipeline code changes; (b) *fully cloud* — replace Doris with a managed warehouse (BigQuery, Redshift, or Snowflake) and Airflow with a managed service (Cloud Composer, MWAA, or Astro), swapping only the `pymysql` connector. The medallion structure and all SQL logic remain unchanged either way. The on-prem path suits when data must stay in-house; the cloud path is justified at sustained volumes beyond a few hundred GB or when multi-region redundancy is needed.

### Pipeline
- **Data quality** — row-count guards, schema validation, and duplicate detection are in place. For production, adopt [Great Expectations](https://greatexpectations.io/) for declarative expectation suites, cross-run validation history, and stakeholder-facing Data Docs reports.

### DevOps
- **CI/CD** — run `pixi run test` + `docker build` on every merge to main. Use **GitHub Actions** for cloud-hosted repositories, or **Jenkins** (Jenkinsfile with stages: test → build → push to private registry → deploy) for on-prem environments where code must not leave the network or build agents need access to internal infrastructure.
- **Monitoring** — For Airflow alerting, add `on_failure_callback` to the DAG (email or Slack); for production, add SLA miss alerts.
