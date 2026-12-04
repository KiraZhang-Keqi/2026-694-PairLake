-- #24: PostgreSQL meta schema, columns exactly as in docs/contracts/warehouse.md ("Meta schema").
-- Idempotent: safe to run on every `make meta` (init.sql only runs on an empty volume).

SET client_min_messages = warning;
CREATE SCHEMA IF NOT EXISTS meta;

-- one row per dataset in the contracts
CREATE TABLE IF NOT EXISTS meta.dataset_registry (
    dataset_id      TEXT PRIMARY KEY,
    layer           TEXT NOT NULL CHECK (layer IN ('raw', 'staging', 'curated', 'warehouse', 'quarantine')),
    location        TEXT NOT NULL,
    format          TEXT NOT NULL CHECK (format IN ('parquet', 'duckdb')),
    partition_cols  TEXT[],
    primary_key     TEXT[],
    price_basis     TEXT CHECK (price_basis IN ('unadjusted', 'split_adjusted_at_ingest')),
    owner           TEXT CHECK (owner IN ('A', 'B', 'C', 'D')),
    contract_doc    TEXT
);

-- one row per data variant (#67)
CREATE TABLE IF NOT EXISTS meta.data_variants (
    variant_id        TEXT PRIMARY KEY,
    source            TEXT NOT NULL,
    cleaning_profile  TEXT NOT NULL,
    universe_mode     TEXT NOT NULL,
    gap_policy        TEXT NOT NULL,
    split_adjust      BOOLEAN NOT NULL,
    ticker_mapping    BOOLEAN NOT NULL,
    dq_exclusions     BOOLEAN NOT NULL,
    description       TEXT,
    config_hash       TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- one row per task run; run_id = <dag_id>.<task_id>.<logical_date>.<try>
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id            TEXT PRIMARY KEY,
    dag_id            TEXT NOT NULL,
    task_id           TEXT NOT NULL,
    variant_id        TEXT REFERENCES meta.data_variants (variant_id),
    logical_date      DATE,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at          TIMESTAMPTZ,
    status            TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'blocked', 'skipped')),
    rows_in           BIGINT,
    rows_out          BIGINT,
    rows_quarantined  BIGINT,
    error             TEXT,
    git_sha           TEXT
);

-- one row per check per run per failure group; result_id = issue_id when passed = false
CREATE TABLE IF NOT EXISTS meta.dq_check_results (
    result_id        BIGSERIAL PRIMARY KEY,
    run_id           TEXT NOT NULL REFERENCES meta.pipeline_runs (run_id),
    variant_id       TEXT REFERENCES meta.data_variants (variant_id),
    dataset_id       TEXT NOT NULL REFERENCES meta.dataset_registry (dataset_id),
    check_name       TEXT NOT NULL,
    severity         TEXT NOT NULL CHECK (severity IN ('critical', 'major', 'minor')),
    action           TEXT NOT NULL CHECK (action IN ('block', 'quarantine', 'fix', 'warn')),
    passed           BOOLEAN NOT NULL,
    rows_checked     BIGINT,
    rows_failed      BIGINT,
    ticker           TEXT,
    date_from        DATE,
    date_to          DATE,
    detail           JSONB,
    quarantine_path  TEXT,
    checked_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- one row per issue x affected pair x variant (#69)
CREATE TABLE IF NOT EXISTS meta.dq_issue_impact (
    impact_id            BIGSERIAL PRIMARY KEY,
    issue_id             BIGINT NOT NULL REFERENCES meta.dq_check_results (result_id),
    variant_id           TEXT NOT NULL REFERENCES meta.data_variants (variant_id),
    baseline_variant_id  TEXT REFERENCES meta.data_variants (variant_id),
    pair_id              TEXT NOT NULL,
    ticker               TEXT NOT NULL,
    overlap_days         INT,
    stage_affected       TEXT CHECK (stage_affected IN ('screening', 'trading')),
    stage_before         TEXT,
    stage_after          TEXT,
    sharpe_before        DOUBLE PRECISION,
    sharpe_after         DOUBLE PRECISION,
    verdict_changed      BOOLEAN,
    run_id               TEXT REFERENCES meta.pipeline_runs (run_id),
    formation_end        DATE   -- the pair's formation window (one pair can be screened in several windows)
);
-- databases created before the column existed
ALTER TABLE meta.dq_issue_impact ADD COLUMN IF NOT EXISTS formation_end DATE;

-- lookups used by the dashboard (#48) and impact (#69)
CREATE INDEX IF NOT EXISTS ix_runs_variant_task ON meta.pipeline_runs (variant_id, task_id, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_checks_run ON meta.dq_check_results (run_id);
CREATE INDEX IF NOT EXISTS ix_checks_issue ON meta.dq_check_results (ticker, date_from, date_to) WHERE NOT passed;
CREATE INDEX IF NOT EXISTS ix_impact_issue ON meta.dq_issue_impact (issue_id);
