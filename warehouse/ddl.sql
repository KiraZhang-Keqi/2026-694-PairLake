-- #32: DuckDB star schema (docs/contracts/warehouse.md). Applied by `python warehouse/init_db.py`.
-- Idempotent: CREATE ... IF NOT EXISTS only; a changed table needs a migration (announce it on #23).
--
-- Foreign keys are documented in comments, not declared: DuckDB rejects UPDATE/DELETE on a row that a
-- declared FK references, which would break the SCD2 update of dim_security (#34) and the delete-then-insert
-- reloads (#33, #44). Referential integrity is checked by the loaders instead (unresolved keys block).
--
-- Keys: surrogate keys INTEGER, assigned once and never changed (init_db.py merges by natural key);
-- date keys INTEGER yyyymmdd.

-- ---------------------------------------------------------------- dimensions

CREATE TABLE IF NOT EXISTS dim_date (            -- one row per calendar day
    date_key        INTEGER PRIMARY KEY,         -- yyyymmdd
    date            DATE NOT NULL,
    year            INTEGER NOT NULL,
    quarter         INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    day             INTEGER NOT NULL,
    day_of_week     INTEGER NOT NULL,            -- 1 = Monday ... 7 = Sunday
    is_trading_day  BOOLEAN NOT NULL,            -- NYSE, processed/calendar/ (#31)
    is_month_end    BOOLEAN NOT NULL             -- last trading day of the month
);

CREATE TABLE IF NOT EXISTS dim_sector (          -- one row per sector (config/sic_to_sector.csv)
    sector_key      INTEGER PRIMARY KEY,
    sector_name     VARCHAR NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_security (        -- SCD Type 2: one row per security per version (#34)
    security_key    INTEGER PRIMARY KEY,         -- one per version
    security_id     VARCHAR NOT NULL,            -- stable across ticker changes: CIK<cik> or T<first ticker>
    ticker          VARCHAR NOT NULL,            -- symbol valid in [valid_from, valid_to]
    cik             BIGINT,
    name            VARCHAR NOT NULL,
    sector_key      INTEGER,                     -- -> dim_sector
    valid_from      DATE NOT NULL,
    valid_to        DATE NOT NULL,               -- 9999-12-31 for the open version
    is_current      BOOLEAN NOT NULL,
    delisted_on     DATE,                        -- last trading day on the primary exchange
    UNIQUE (security_id, valid_from)
);

CREATE TABLE IF NOT EXISTS dim_variant (         -- one row per data variant (meta.data_variants, #67)
    variant_key       INTEGER PRIMARY KEY,
    variant_id        VARCHAR NOT NULL UNIQUE,
    source            VARCHAR NOT NULL,
    cleaning_profile  VARCHAR NOT NULL,
    split_adjust      BOOLEAN NOT NULL,
    gap_policy        VARCHAR NOT NULL,
    ticker_mapping    BOOLEAN NOT NULL,
    dq_exclusions     BOOLEAN NOT NULL,
    universe_mode     VARCHAR NOT NULL,
    description       VARCHAR,
    config_hash       VARCHAR                    -- from meta.data_variants; changes when the definition changes
);

-- ---------------------------------------------------------------- facts

CREATE TABLE IF NOT EXISTS fact_daily_price (    -- processed/prices/ (#33)
    variant_key     INTEGER NOT NULL,            -- -> dim_variant
    security_key    INTEGER NOT NULL,            -- -> dim_security, as of trade date
    date_key        INTEGER NOT NULL,            -- -> dim_date
    source_ticker   VARCHAR NOT NULL,            -- raw symbol (audit for the ticker-change scenario)
    open            DOUBLE,
    high            DOUBLE,
    low             DOUBLE,
    close           DOUBLE,                      -- unadjusted traded price
    adj_close       DOUBLE,                      -- price used by pairs
    volume          BIGINT,
    split_factor    DOUBLE,
    ret_1d          DOUBLE,
    is_filled       BOOLEAN NOT NULL,
    run_id          VARCHAR NOT NULL
    -- unique (variant_key, security_key, date_key), enforced by warehouse/load_prices.py (unique_key check,
    -- delete-then-insert per window). No PRIMARY KEY: its index cost ~110 MiB of a 290 MiB file (256 MB target).
);

CREATE TABLE IF NOT EXISTS fact_pair_funnel (    -- curated/pair_funnel/ (#44)
    variant_key        INTEGER NOT NULL,
    pair_id            VARCHAR NOT NULL,         -- ticker_a:ticker_b
    security_key_a     INTEGER NOT NULL,         -- as of formation_end
    security_key_b     INTEGER NOT NULL,
    sector_key         INTEGER NOT NULL,
    formation_start    DATE NOT NULL,
    formation_end_key  INTEGER NOT NULL,
    n_obs              INTEGER NOT NULL,
    stage_reached      VARCHAR NOT NULL,         -- same_sector | correlated | cointegrated | traded
    reject_reason      VARCHAR,
    reject_detail      VARCHAR,
    corr               DOUBLE,
    coint_pvalue       DOUBLE,
    corr_threshold     DOUBLE NOT NULL,
    coint_threshold    DOUBLE NOT NULL,
    run_id             VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, pair_id, formation_end_key)
);

CREATE TABLE IF NOT EXISTS fact_pair_stats (     -- curated/pair_stats/ (#44)
    variant_key        INTEGER NOT NULL,
    pair_id            VARCHAR NOT NULL,
    security_key_a     INTEGER NOT NULL,
    security_key_b     INTEGER NOT NULL,
    formation_start    DATE NOT NULL,
    formation_end_key  INTEGER NOT NULL,
    n_obs              INTEGER NOT NULL,
    corr               DOUBLE NOT NULL,
    hedge_ratio        DOUBLE NOT NULL,
    intercept          DOUBLE NOT NULL,
    coint_pvalue       DOUBLE NOT NULL,
    half_life          DOUBLE,
    spread_mean        DOUBLE NOT NULL,
    spread_std         DOUBLE NOT NULL,
    run_id             VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, pair_id, formation_end_key)
);

CREATE TABLE IF NOT EXISTS fact_signal (         -- curated/signals/ (#44)
    variant_key     INTEGER NOT NULL,
    pair_id         VARCHAR NOT NULL,
    param_set_id    VARCHAR NOT NULL,            -- lb<lookback>_in<entry_z>_out<exit_z>
    date_key        INTEGER NOT NULL,
    price_a         DOUBLE NOT NULL,
    price_b         DOUBLE NOT NULL,
    spread          DOUBLE NOT NULL,
    spread_mean     DOUBLE,
    spread_std      DOUBLE,
    zscore          DOUBLE,
    signal          VARCHAR NOT NULL,            -- LONG_SPREAD | SHORT_SPREAD | EXIT | HOLD
    position        TINYINT NOT NULL,            -- at the close of the day: +1 / -1 / 0
    run_id          VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, pair_id, param_set_id, date_key)
);

CREATE TABLE IF NOT EXISTS daily_position_snapshots (
    variant_key  INTEGER NOT NULL,
    state_date   DATE NOT NULL,
    open_count   INTEGER NOT NULL,
    run_id       VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, state_date)
);

CREATE TABLE IF NOT EXISTS daily_position_state (
    variant_key           INTEGER NOT NULL,
    state_date            DATE NOT NULL,
    pair_id               VARCHAR NOT NULL,
    param_set_id          VARCHAR NOT NULL,
    position              TINYINT NOT NULL,
    model_formation_start DATE NOT NULL,
    model_formation_end   DATE NOT NULL,
    model_hedge_ratio     DOUBLE NOT NULL,
    price_a               DOUBLE NOT NULL,
    price_b               DOUBLE NOT NULL,
    PRIMARY KEY (variant_key, state_date, pair_id, param_set_id)
);

CREATE TABLE IF NOT EXISTS fact_backtest_result (  -- curated/backtest/ (#44)
    variant_key     INTEGER NOT NULL,
    pair_id         VARCHAR NOT NULL,
    param_set_id    VARCHAR NOT NULL,
    lookback        INTEGER NOT NULL,
    entry_z         DOUBLE NOT NULL,
    exit_z          DOUBLE NOT NULL,
    test_start_key  INTEGER NOT NULL,
    test_end        DATE NOT NULL,
    n_days          INTEGER NOT NULL,
    n_trades        INTEGER NOT NULL,
    days_in_market  INTEGER NOT NULL,
    total_return    DOUBLE NOT NULL,
    sharpe          DOUBLE,
    max_drawdown    DOUBLE NOT NULL,
    worst_day       DOUBLE NOT NULL,
    run_id          VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, pair_id, param_set_id, test_start_key)
);
