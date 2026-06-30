-- =============================================================================
-- Sales Data Warehouse – schema initialisation (Apache Doris)
-- Executed by sql/init_doris.sh after the cluster is healthy.
-- =============================================================================


-- =============================================================================
-- Bronze — raw ingest
-- =============================================================================

-- Every source row is kept as-is (DUPLICATE KEY).
CREATE TABLE IF NOT EXISTS raw_sales (
    id               BIGINT         NOT NULL AUTO_INCREMENT,
    transaction_date DATETIME,
    customer_id      VARCHAR(100),
    product_id       VARCHAR(100),
    category         VARCHAR(100),
    store_location   VARCHAR(200),
    quantity         DECIMAL(12, 4),
    unit_price       DECIMAL(12, 4),
    discount_pct     DECIMAL(7, 6),   -- fractional: 0.10 = 10 %
    total_amount     DECIMAL(14, 4),
    payment_method   VARCHAR(100),
    datasource       VARCHAR(100),    -- identifies the originating dataset config
    loaded_at        DATETIME        DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");


-- =============================================================================
-- Silver — cleaned dimensions + transaction-grain fact
-- =============================================================================

-- SCD Type 2: each attribute change creates a new row; old row gets valid_to set.
-- is_current = TRUE marks the active version; valid_to is the exclusive end date.
CREATE TABLE IF NOT EXISTS dim_store (
    location   VARCHAR(200) NOT NULL,
    valid_from DATE         NOT NULL,
    store_id   BIGINT       NOT NULL AUTO_INCREMENT,
    name       VARCHAR(200) NOT NULL DEFAULT '',
    valid_to   DATE,
    is_current BOOLEAN      NOT NULL DEFAULT 1,
    created_at DATETIME     DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME     DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
)
UNIQUE KEY(location, valid_from)
DISTRIBUTED BY HASH(location) BUCKETS 1
PROPERTIES (
    "replication_num"                  = "1",
    "enable_unique_key_merge_on_write" = "true"
);

-- Type 1 — no history tracked. Merge-on-write replaces the whole row on insert
-- (regenerating AUTO_INCREMENT), so callers must skip names already present.
CREATE TABLE IF NOT EXISTS dim_category (
    name        VARCHAR(100) NOT NULL,
    category_id BIGINT       NOT NULL AUTO_INCREMENT,
    created_at  DATETIME     DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME     DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
)
UNIQUE KEY(name)
DISTRIBUTED BY HASH(name) BUCKETS 1
PROPERTIES (
    "replication_num"                  = "1",
    "enable_unique_key_merge_on_write" = "true"
);

-- SCD Type 2: tracked attributes are name and category_id.
-- abc_quantity / abc_amount are Type 1 — updated in place on the is_current row.
CREATE TABLE IF NOT EXISTS dim_product (
    product_code VARCHAR(100) NOT NULL,
    valid_from   DATE         NOT NULL,
    product_id   BIGINT       NOT NULL AUTO_INCREMENT,
    name         VARCHAR(500) NOT NULL DEFAULT '',
    category_id  BIGINT,
    abc_quantity VARCHAR(1),           -- A | B | C  (Type 1 — always current)
    abc_amount   VARCHAR(1),           -- A | B | C  (Type 1 — always current)
    valid_to     DATE,
    is_current   BOOLEAN      NOT NULL DEFAULT 1,
    created_at   DATETIME     DEFAULT CURRENT_TIMESTAMP,
    updated_at   DATETIME     DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
)
UNIQUE KEY(product_code, valid_from)
DISTRIBUTED BY HASH(product_code) BUCKETS 1
PROPERTIES (
    "replication_num"                  = "1",
    "enable_unique_key_merge_on_write" = "true"
);

-- One row per source transaction with surrogate keys resolved and invalid rows dropped.
-- daily_sales_agg and store_lfl read from here, not from raw_sales.
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_date DATE           NOT NULL,
    store_id         BIGINT         NOT NULL,
    product_id       BIGINT         NOT NULL,
    customer_id      VARCHAR(100)   NOT NULL,
    quantity         DECIMAL(12, 4) NOT NULL,
    unit_price       DECIMAL(12, 4) NOT NULL,
    discount_pct     DECIMAL(7, 6)  NOT NULL DEFAULT 0,
    total_amount     DECIMAL(14, 4) NOT NULL,
    payment_method   VARCHAR(100),
    loaded_at        DATETIME       DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(transaction_date, store_id, product_id)
DISTRIBUTED BY HASH(transaction_date) BUCKETS 1
PROPERTIES ("replication_num" = "1");


-- =============================================================================
-- Gold — aggregates and analysis
-- =============================================================================

-- Daily revenue / quantity / customer metrics aggregated by (date, store, product).
CREATE TABLE IF NOT EXISTS daily_sales_agg (
    sale_date             DATE           NOT NULL,
    store_id              BIGINT         NOT NULL,
    product_id            BIGINT         NOT NULL,
    total_revenue         DECIMAL(14, 4) NOT NULL DEFAULT 0,
    total_quantity        DECIMAL(14, 4) NOT NULL DEFAULT 0,
    total_transactions    INT            NOT NULL DEFAULT 0,
    unique_customers      INT            NOT NULL DEFAULT 0,
    weighted_avg_discount DECIMAL(7, 6)  NOT NULL DEFAULT 0,
    created_at            DATETIME       DEFAULT CURRENT_TIMESTAMP,
    updated_at            DATETIME       DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
)
UNIQUE KEY(sale_date, store_id, product_id)
DISTRIBUTED BY HASH(sale_date) BUCKETS 1
PROPERTIES (
    "replication_num"                  = "1",
    "enable_unique_key_merge_on_write" = "true"
);

-- LFL status per (year, month, store), restricted to store-months that traded in
-- both the current and previous year: 'yes' when days_curr >= days_prev, else 'no'.
-- days_curr / days_prev are stored alongside the status for analysis.
CREATE TABLE IF NOT EXISTS store_lfl (
    year       SMALLINT   NOT NULL,
    month      SMALLINT   NOT NULL,
    store_id   BIGINT     NOT NULL,
    status     VARCHAR(3) NOT NULL DEFAULT 'no',
    days_curr  INT        NOT NULL DEFAULT 0,
    days_prev  INT        NOT NULL DEFAULT 0,
    created_at DATETIME   DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME   DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
)
UNIQUE KEY(year, month, store_id)
DISTRIBUTED BY HASH(year, month) BUCKETS 1
PROPERTIES (
    "replication_num"                  = "1",
    "enable_unique_key_merge_on_write" = "true"
);
