#!/usr/bin/env python3
"""
PairLake issue board — spec v2 (aligned with professor feedback, 2026-10).

What changed vs. v1 (see MIGRATION_CHANGES.md for the full list):
  * New P0 epic "Scenarios: Bad data -> bad conclusions" — the platform-value story.
  * New concept: data variants (source x cleaning profile x universe) so every
    result can be shown before/after.
  * DQ checks now have a severity + automatic action and an impact table
    (data issue -> affected pairs).
  * Dashboard re-centred on issues, audit trail and before/after comparison.
  * Benchmarks kept, but downgraded (none is P0 anymore).
  * One owner scheme (A-D) everywhere; v1 used both M1-M4 and A-D.

Modes (GitHub CLI required, run inside your local clone, `gh auth login` first):
    python3 pairlake_issues.py --preview            # writes ISSUES_PREVIEW.md, touches nothing
    python3 pairlake_issues.py --map                # regenerates the board tables in "Architecture Map.md"
    python3 pairlake_issues.py --migrate --dry-run  # shows what would change on GitHub
    python3 pairlake_issues.py --migrate            # updates #1-#62 in place, creates new issues
    python3 pairlake_issues.py --create             # fresh, empty repo only (v1 behaviour)
Options:
    --repo owner/name        default: current clone
    --project N              also add newly created issues to GitHub Project number N
                             (needs `gh auth refresh -s project`)
    --force                  skip the title safety check

--migrate is safe to re-run: it compares every issue with the spec and only
patches what differs. Before patching an issue it saves the current body to
backup/issue-<N>.md. Labels that are not managed by this script (e.g. "bug")
are kept.
"""
import argparse, json, os, re, subprocess, sys

MARKER = "<!-- pairlake-spec v2 -->"

# ------------------------------------------------------------------ config
PHASES = {
    1: "Phase 1: Foundation & Prototype",
    2: "Phase 2: Raw & Staging",
    3: "Phase 3: End-to-End Pipeline",
    4: "Phase 4: Pairs, Variants & Signals",
    5: "Phase 5: Scenarios & Benchmarks",
    6: "Phase 6: Delivery",
}
OLD_PHASES = {  # v1 milestone titles -> renamed in place by --migrate
    1: "Phase 1: Foundation",
    4: "Phase 4: Pairs & Signals",
    5: "Phase 5: Experiments & Evidence",
}
OWNERS = {
    "A": "Platform & orchestration — Docker, Airflow, failure handling, run/issue inspector",
    "B": "Ingestion & Spark — sources, raw, staging, split/gap detection",
    "C": "Contracts, metadata & warehouse — contracts, variants, DQ framework, impact, DuckDB",
    "D": "Pairs, scenarios & app — pair logic, variant runs, comparison + audit pages",
    "all": "Whole team",
}
LABELS = {
    "P0": ("b60205", "Blocks other work or core to the platform story"),
    "P1": ("fbca04", "Core scope"),
    "P2": ("c5def5", "Stretch — only if on track"),
    **{f"phase-{i}": ("0e8a16", PHASES[i]) for i in PHASES},
    "owner:A": ("1f77b4", OWNERS["A"][:100]),
    "owner:B": ("ff7f0e", OWNERS["B"][:100]),
    "owner:C": ("2ca02c", OWNERS["C"][:100]),
    "owner:D": ("9467bd", OWNERS["D"][:100]),
    "owner:all": ("7f7f7f", OWNERS["all"]),
    "scenario": ("d93f0b", "Platform-value scenario: bad data -> bad conclusion"),
}
OBSOLETE_LABELS = ["owner:M1", "owner:M2", "owner:M3", "owner:M4"]
MANAGED = re.compile(r"^(P[012]|phase-\d|owner:.*|scenario)$")

# v1 issue numbers on GitHub (taken from ISSUES_PREVIEW.md / Architecture Map.md).
# --migrate verifies each title before touching the issue.
LEGACY = {
    "infra": (1, "Infra: Local Docker environment"),
    "contracts": (2, "Docs: Data sources & layer contracts"),
    "raw": (3, "Ingest: Raw layer (Bronze)"),
    "meta": (4, "Quality: Metadata & data-quality framework"),
    "staging": (5, "Spark: Staging layer (Silver)"),
    "warehouse": (6, "Warehouse: DuckDB star schema"),
    "dag": (7, "Orchestration: Airflow daily DAG"),
    "pairs": (8, "Pairs: Screening, signals & backtest (Gold)"),
    "dash": (9, "Dashboard: Streamlit app"),
    "bench": (10, "Benchmark: Experiments & evidence"),
    "delivery": (11, "Delivery: Report, README & demo"),
    "repo": (12, "Infra: Repo structure and PR conventions"),
    "compose_base": (13, "Infra: docker-compose base (PostgreSQL + MinIO)"),
    "compose_airflow_spark": (14, "Infra: Airflow + PySpark image with MinIO (S3A) access"),
    "compose_duck_streamlit": (15, "Infra: DuckDB volume + Streamlit service"),
    "bootstrap": (16, "Infra: Teammate environment bootstrap"),
    "connectivity": (17, "Infra: Verify end-to-end connectivity"),
    "sources": (18, "Docs: Data source survey"),
    "universe": (19, "Docs: Development vs. full universe"),
    "contract_raw": (20, "Docs: Raw layer contract"),
    "contract_staging": (21, "Docs: Staging layer contract"),
    "contract_curated": (22, "Docs: Curated layer contract"),
    "contract_wh": (23, "Docs: Warehouse contract (star schema)"),
    "meta_schema": (24, "Quality: PostgreSQL meta schema + logging helper"),
    "dq_framework": (25, "Quality: DQ check framework v1"),
    "ingest_prices": (26, "Ingest: Daily price ingestion to MinIO"),
    "ingest_securities": (27, "Ingest: Security master (tickers, sectors, delisted)"),
    "ingest_actions": (28, "Ingest: Splits and dividends"),
    "spark_clean": (29, "Spark: Cleaning job (types + dedup)"),
    "spark_adjust": (30, "Spark: Split adjustment + daily returns"),
    "calendar": (31, "Quality: Trading calendar + gap checks"),
    "wh_ddl": (32, "Warehouse: DuckDB DDL"),
    "wh_load_prices": (33, "Warehouse: Idempotent load of fact_daily_price"),
    "wh_scd2": (34, "Warehouse: SCD Type 2 for dim_security"),
    "dag_v1": (35, "Orchestration: Daily DAG v1 (extract → clean → load)"),
    "dag_idem": (36, "Orchestration: Idempotency + backfill test"),
    "backfill_full": (37, "Ingest: Full-universe historical backfill"),
    "dag_fail": (38, "Orchestration: Failure handling tests"),
    "pairs_gen": (39, "Pairs: Pair generation + correlation filter"),
    "pairs_coint": (40, "Pairs: Cointegration test (Engle-Granger)"),
    "pairs_funnel": (41, "Pairs: Pair-count funnel"),
    "pairs_signal": (42, "Pairs: Rolling z-score + signals"),
    "pairs_backtest": (43, "Pairs: Backtest with parameter grid"),
    "wh_load_curated": (44, "Warehouse: Load pair stats, signals, backtest"),
    "dag_v2": (45, "Orchestration: DAG v2 with pair + signal tasks"),
    "dash_summary": (46, "Dashboard: Summary tables refreshed by DAG"),
    "dash_pairs": (47, "Dashboard: Pair explorer page"),
    "dash_dq": (48, "Dashboard: Data-quality monitoring page"),
    "bench_rowcol": (49, "Benchmark: Row store vs. column store"),
    "bench_partition": (50, "Benchmark: Partition pruning + sort-based skipping"),
    "bench_index": (51, "Benchmark: PostgreSQL indexes with EXPLAIN ANALYZE"),
    "bench_skew": (52, "Benchmark: Spark data skew (salting / repartition)"),
    "bench_survivor": (53, "Benchmark: Survivorship bias"),
    "dq_splits": (54, "Quality: Split detection report"),
    "dq_gaps": (55, "Quality: Gap distribution + fill policy"),
    "bench_join": (56, "Benchmark: Broadcast vs. shuffle join"),
    "bench_window": (57, "Benchmark: Rolling stats — DuckDB SQL vs. Spark"),
    "bench_config": (58, "Benchmark: Resource config per experiment"),
    "lineage": (59, "Delivery: Data lineage diagram"),
    "readme_demo": (60, "Delivery: README + one-command demo"),
    "report": (61, "Delivery: Final report"),
    "presentation": (62, "Delivery: Presentation + demo rehearsal"),
}

PARENTS, SUBS = [], []

def P(key, title, phase, prio, goal, dod):
    PARENTS.append(dict(key=key, title=title, phase=phase, prio=prio, goal=goal, dod=dod))

def S(key, title, parent, phase, prio, owner, prereq, steps, dod, extra_labels=()):
    SUBS.append(dict(key=key, title=title, parent=parent, phase=phase, prio=prio, owner=owner,
                     prereq=prereq, steps=steps, dod=dod, extra=list(extra_labels)))

SCENARIO_DOD = [
    "Before/after table: same pairs and parameters, variant X vs. variant Y — pairs found, Sharpe, return, # trades, and which pairs flip from accepted to rejected (or back)",
    "Detection evidence: the check that fired, its row in `meta.dq_check_results`, and the automatic action the pipeline took",
    "Impact evidence: rows in `meta.dq_issue_impact` linking the issue to the affected pairs",
    "One demo visual + a one-paragraph narrative in `experiments/scenarios/<name>/README.md`",
]

# ================================================================ PARENTS
P("infra", "Infra: Local Docker environment", 1, "P0",
  "One docker-compose stack (PostgreSQL, MinIO, Airflow, PySpark, DuckDB, Streamlit) that runs identically on all four laptops. Zero cost, no cloud accounts.",
  ["All sub-issues closed", "Every member can run `docker compose up` and pass the connectivity check"])
P("contracts", "Docs: Data sources & layer contracts", 1, "P0",
  "Choose data sources and freeze the schema at every handoff (raw → staging → curated → warehouse) in `docs/contracts/`. Every layer carries `variant_id` and `run_id` so any result can be compared across data variants.",
  ["All contracts merged and approved by their downstream owner", "`variant_id` / `run_id` present in staging, curated and warehouse contracts"])
P("raw", "Ingest: Raw layer (Bronze)", 2, "P0",
  "Pull prices (two sources), securities incl. delisted, and corporate actions from free sources into MinIO `s3://lake/raw/`, unchanged, partitioned by source and date.",
  ["Dev universe fully ingested from both sources", "Full-universe backfill done (≥ 1M price rows — course requirement)"])
P("meta", "Quality: Metadata, data-quality framework & impact tracking", 2, "P0",
  "PostgreSQL `meta` schema plus a reusable check framework used by every layer. Each check has a severity and an automatic action (block / quarantine / fix / warn), and every detected issue is linked to the pairs it affects.",
  ["Checks run at raw, staging and curated", "Results visible in `meta.dq_check_results`", "`meta.dq_issue_impact` answers: which pairs did this data issue touch?"])
P("staging", "Spark: Staging layer (Silver)", 2, "P0",
  "Typed, deduplicated, split-adjusted prices with daily returns in `s3://lake/processed/`, written once per data variant.",
  ["Staging output matches its contract", "Known splits show no artificial price drop in the adjusted variant", "Unadjusted variant kept for before/after scenarios"])
P("warehouse", "Warehouse: DuckDB star schema", 2, "P0",
  "Star schema in DuckDB loaded idempotently from curated Parquet, with `dim_variant` so every fact can be sliced by data variant.",
  ["All fact and dimension tables loaded", "Re-loading any partition leaves counts unchanged"])
P("dag", "Orchestration: Airflow daily DAG", 3, "P0",
  "One daily DAG that runs every stage, routes DQ results by severity, logs row counts, retries failures, supports backfill, and can re-run the pipeline for a chosen data variant.",
  ["DAG runs green end-to-end", "Idempotency and failure tests documented"])
P("pairs", "Pairs: Screening, signals & backtest (Gold)", 4, "P0",
  "Screen same-sector pairs, test cointegration, generate z-score signals and backtest them in PySpark — once per data variant, recording why each pair was accepted or rejected.",
  ["Signals, backtest and pair-funnel results in `s3://lake/curated/`, keyed by `variant_id`", "Funnel chart produced per variant"])
P("dash", "Dashboard: Platform-value app (issues, audit trail, before/after)", 4, "P0",
  "A Streamlit app that shows what a notebook cannot: which data issues the pipeline found, what it did about them, and how each one changed the conclusions. Price/return charts are supporting views only.",
  ["Issue inspector, pair audit trail and before/after comparison pages work from a fresh `docker compose up`", "No page is primarily a price chart or a top-pairs ranking"])
P("bench", "Benchmark: Performance experiments", 5, "P1",
  "Storage, SQL and Spark performance evidence for the data-management side of the course (A3 table). Kept in scope but secondary to the scenarios.",
  ["Every experiment has a folder in `experiments/` with results + chart + config"])
P("delivery", "Delivery: Report, README & demo", 6, "P0",
  "Final report, reproducible demo and presentation, built around the scenarios: bad data → detection → handling → changed conclusion.",
  ["Report submitted", "Demo runs from README on a clean machine"])
P("scen", "Scenarios: Bad data → bad conclusions (platform value)", 5, "P0",
  "Show the value of the platform, not of the strategy. Each scenario follows the same arc: a real or injected data problem → the pipeline detects it → handles it automatically → the conclusion changes, shown before/after. Covers stock splits, missing days / corrupted data, ticker changes, source disagreement, survivorship bias, and the headline case: a pair that looks profitable before cleaning and fails after.",
  ["All scenario sub-issues closed with the shared scenario DoD", "Each scenario has one demo visual used in the presentation"])

# ========================================================== SUB-ISSUES
# ---------- Infra (owner A — mostly done)
S("repo", "Infra: Repo structure and PR conventions", "infra", 1, "P0", "A", [],
  ["Create folders: `ingestion/`, `dags/`, `spark_jobs/`, `warehouse/`, `dashboard/`, `dq/`, `docs/contracts/`, `experiments/`",
   "Add `.gitignore` (data/, *.parquet, *.duckdb, .env)",
   "Add `.github/pull_request_template.md` (what / why / how tested / linked issue)",
   "Protect `main`: PR required, 1 approving review",
   "Branch naming: `feature/<issue#>-short-name`"],
  ["Every member has merged one test PR through review", "Folder layout on `main`"])

S("compose_base", "Infra: docker-compose base (PostgreSQL + MinIO)", "infra", 1, "P0", "A", ["repo"],
  ["Add `postgres:16` service, port 5432, volume `pgdata`, init script creating databases `pairlake` and `airflow`",
   "Add `minio/minio` service, ports 9000 (API) / 9001 (console), volume `miniodata`",
   "Add one-shot `minio/mc` service: `mc alias set local http://minio:9000 ...` then `mc mb -p local/lake`",
   "Move all credentials to `.env`; commit `.env.example` only",
   "Run `docker compose up -d` and open http://localhost:9001"],
  ["Bucket `lake` exists after a fresh `docker compose up`", "`psql -h localhost -U <user> pairlake` connects"])

S("compose_airflow_spark", "Infra: Airflow + PySpark image with MinIO (S3A) access", "infra", 1, "P0", "A", ["compose_base"],
  ["Write `docker/airflow/Dockerfile` from `apache/airflow:2.9.3`; install OpenJDK 17, `pyspark==3.5.*`, `duckdb`, `yfinance`, `s3fs`, `pyarrow`, `statsmodels`",
   "Download `hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.262.jar` into the image",
   "Add `airflow-init`, `airflow-webserver` (port 8080), `airflow-scheduler`; metadata DB = the `airflow` database",
   "Create `spark_jobs/common/spark.py` that builds a SparkSession with `fs.s3a.endpoint=http://minio:9000`, `fs.s3a.path.style.access=true`, `fs.s3a.connection.ssl.enabled=false`",
   "Set Spark memory limits in `.env` (e.g. driver 2g) and compose `mem_limit`"],
  ["Airflow UI loads at http://localhost:8080", "`spark-submit` inside the scheduler container writes and reads a test Parquet at `s3a://lake/tmp/`"])

S("compose_duck_streamlit", "Infra: DuckDB volume + Streamlit service", "infra", 1, "P1", "A", ["compose_base"],
  ["Create shared volume `warehouse` mounted at `/opt/warehouse` in Airflow and Streamlit",
   "Add `streamlit` service (python:3.11-slim + `streamlit duckdb`), port 8501, runs `dashboard/app.py`",
   "Configure DuckDB `httpfs`: `SET s3_endpoint='minio:9000'; SET s3_url_style='path'; SET s3_use_ssl=false;`",
   "Placeholder `app.py` that prints `SELECT 42` from DuckDB"],
  ["http://localhost:8501 shows the query result", "DuckDB can `read_parquet('s3://lake/tmp/*.parquet')`"])

S("bootstrap", "Infra: Teammate environment bootstrap", "infra", 1, "P0", "A", ["compose_airflow_spark", "compose_duck_streamlit"],
  ["Write `docs/setup.md`: prerequisites (Docker Desktop, RAM ≥ 8 GB allocated), clone, copy `.env.example` → `.env`",
   "Add `Makefile` targets: `up`, `down`, `reset` (drop volumes), `logs`",
   "Each member follows the doc on their own laptop and comments OS + result on this issue",
   "Fix any OS-specific problem (Windows line endings, Apple Silicon images) in the doc"],
  ["4 comments confirming a clean start on each laptop"])

S("connectivity", "Infra: Verify end-to-end connectivity", "infra", 1, "P0", "A", ["bootstrap"],
  ["Write `scripts/healthcheck.py`: Postgres `SELECT 1`, MinIO list bucket, Spark read/write `s3a://lake/tmp/`, DuckDB read same file",
   "Add a `healthcheck` DAG in Airflow that runs the script",
   "Add `make check` target"],
  ["`make check` prints 4 × OK", "`healthcheck` DAG green in Airflow"])

# ---------- Prototype + storyline (whole team, do these now)
S("proto", "Scenario: Notebook prototype — one pair, before vs. after cleaning", "scen", 1, "P0", "all", [],
  ["Work in a notebook (Claude / Copilot / Replit is fine) — no Docker, no Airflow; goal is to find workflow and data problems early",
   "Pick 15–20 tickers that contain known problems: NVDA (10:1 split 2024-06-10), AAPL (4:1 split 2020-08-31), META (ticker change from FB 2022-06-09), at least one delisted ticker, and same-sector peers for each",
   "Download unadjusted and adjusted prices from yfinance and the same tickers from Stooq",
   "Run correlation → cointegration → z-score → simple backtest on (a) raw unadjusted and (b) split-adjusted prices",
   "Produce one before/after table: pairs found, Sharpe, # trades, which pairs flip",
   "List every surprise (missing days, source mismatches, missing delisted data, slow steps) in `prototype/FINDINGS.md`",
   "Bring findings to the contract issues (#20–#23) before they are frozen"],
  ["`prototype/` notebook + `FINDINGS.md` committed",
   "At least one pair whose verdict changes between raw and adjusted data (or a written explanation why none did)",
   "Contracts updated with anything the prototype revealed"],
  extra_labels=["scenario"])

# ---------- Contracts & sources
S("sources", "Docs: Data source survey", "contracts", 1, "P0", "B", [],
  ["Test yfinance `yf.download(..., auto_adjust=False, actions=True)` and Stooq on 20 tickers; compare coverage, raw close, adjusted close — Stooq becomes the second source for the source-disagreement scenario",
   "Check rate limits and terms of use for each source",
   "SEC tickers: `https://www.sec.gov/files/company_tickers.json` (needs a `User-Agent` header with an email)",
   "Sector mapping: SIC code from `data.sec.gov/submissions/CIK##########.json`, fallback yfinance `Ticker.info['sector']`",
   "Delisted tickers (blocks the survivorship scenario — decide now, not in Phase 5): find a free point-in-time constituent list (e.g. historical S&P 500 membership lists published on GitHub / Wikipedia change tables) AND check which delisted tickers still return prices from yfinance / Stooq; record coverage",
   "Write `docs/sources.md` with primary + fallback per dataset"],
  ["`docs/sources.md` merged",
   "Decision recorded for prices (primary + second source), securities, sectors, splits, delisted",
   "Delisted coverage measured: N delisted tickers with usable price history"])

S("universe", "Docs: Development vs. full universe", "contracts", 1, "P0", "C", ["sources"],
  ["Dev universe: 2 sectors (one large e.g. Technology, one small e.g. Utilities), ~200 tickers, 3 years",
   "Dev universe must include every scenario ticker: NVDA, AAPL, TSLA, META/FB, the delisted tickers found in the survey, and tickers with known gaps",
   "Full universe: all common stocks on the SEC list with a sector (+ delisted where available), 10+ years",
   "Estimate row counts and Parquet size for both",
   "Write `docs/dataset_sizes.md` and `config/universe_dev.csv`"],
  ["Team agrees in a comment", "Ticker list file committed", "Full universe estimate ≥ 1M price rows (course requirement)"])

S("contract_raw", "Docs: Raw layer contract", "contracts", 1, "P0", "C", ["sources"],
  ["Define `raw/prices/source=<yfinance|stooq>/dt=YYYY-MM-DD/*.parquet`: columns, types, one file per ticker or per batch",
   "Store unadjusted close and the source's own adjusted close side by side; never pre-adjust in raw",
   "Define `raw/securities/` (incl. delisted flag, delist date) and `raw/corporate_actions/` layouts",
   "Rule: raw values are never modified; add `ingested_at` and `source` columns only",
   "Write `docs/contracts/raw.md`"],
  ["Approved by B (ingests and cleans raw)"])

S("contract_staging", "Docs: Staging layer contract", "contracts", 1, "P0", "C", ["contract_raw"],
  ["Define `processed/prices/variant_id=<id>/dt=.../`: `ticker, trade_date, open, high, low, close, adj_close, volume, split_factor, ret_1d, is_filled, variant_id, run_id`",
   "Define data variants = source × cleaning profile × universe mode, e.g. `yf_raw_survivors`, `yf_splitadj_survivors`, `yf_clean_survivors`, `yf_clean_pit` (point-in-time incl. delisted), `stooq_clean_survivors`",
   "Primary key `(variant_id, ticker, trade_date)`; sort order `(ticker, trade_date)`",
   "Define quarantine area `s3://lake/quarantine/<layer>/` for rows removed by DQ checks (with reason)",
   "Document split-adjustment formula and missing-day handling",
   "Write `docs/contracts/staging.md`"],
  ["Approved by B (producer) and D (consumer)"])

S("contract_curated", "Docs: Curated layer contract", "contracts", 1, "P0", "C", ["contract_staging"],
  ["Define `curated/pair_stats/`, `curated/signals/`, `curated/backtest/` columns and grains; every table carries `variant_id` and `run_id`",
   "Define `curated/pair_funnel/`: one row per `(variant_id, pair_id)` with the last stage reached (same_sector / correlated / cointegrated / traded) and the reject reason",
   "Pair key convention: `ticker_a < ticker_b` alphabetically; ticker = continuous security id after ticker-change mapping",
   "Write `docs/contracts/curated.md`"],
  ["Approved by D (producer) and C (warehouse)"])

S("contract_wh", "Docs: Warehouse contract (star schema)", "contracts", 1, "P0", "C", ["contract_curated"],
  ["List every table with grain: `dim_date`, `dim_sector`, `dim_security` (SCD2), `dim_variant`, `fact_daily_price`, `fact_pair_stats`, `fact_pair_funnel`, `fact_signal`, `fact_backtest_result`",
   "Draw the star schema in `docs/contracts/warehouse.md` (Mermaid)",
   "Define `meta` schema tables: `dataset_registry`, `data_variants`, `pipeline_runs` (with `variant_id`), `dq_check_results` (with severity + action), `dq_issue_impact`"],
  ["Approved by the whole team", "Any later change is announced on this issue"])

# ---------- Meta & quality (foundation part)
S("meta_schema", "Quality: PostgreSQL meta schema + logging helper", "meta", 2, "P0", "C", ["contract_wh", "connectivity"],
  ["Write `warehouse/meta_ddl.sql` for `meta.dataset_registry`, `meta.data_variants`, `meta.pipeline_runs`, `meta.dq_check_results`, `meta.dq_issue_impact`",
   "Write `dq/meta_log.py` with `log_run_start(variant_id)`, `log_run_end(rows_in, rows_out, status)`, `log_check(...)`, `log_impact(...)`",
   "Register every dataset from the contracts in `dataset_registry`"],
  ["A test script inserts and reads back one run, one check and one impact row"])

S("dq_framework", "Quality: DQ check framework v1 (severity + automatic action)", "meta", 2, "P0", "C", ["meta_schema"],
  ["Define `Check` interface: `name, table, severity, action, run(df) -> (passed, failed_rows)`",
   "Severity/action: `block` (stop downstream), `quarantine` (move failed rows to `s3://lake/quarantine/`, continue), `fix` (apply a known correction, e.g. split adjustment), `warn` (log only)",
   "Implement built-ins: `not_null`, `unique_key`, `row_count_gt`, `value_between`, `schema_matches`, `price_jump` (|ret_1d| > threshold)",
   "Works for both Spark and pandas DataFrames",
   "Results (incl. action taken and affected tickers/dates) written through `dq/meta_log.py`",
   "Write `dq/README.md`: how each owner adds checks for their layer"],
  ["≥ 5 checks run on raw prices", "Results appear in `meta.dq_check_results` with severity and action", "One quarantine example visible in MinIO"])

S("variant_registry", "Quality: Data variant registry + variant config", "meta", 2, "P0", "C", ["meta_schema", "contract_staging"],
  ["Write `config/variants.yml`: one entry per variant with `source`, `cleaning_profile` (which fixes are on: split_adjust, gap_policy, ticker_mapping, dq_exclusions) and `universe_mode` (survivors / point_in_time)",
   "Load it into `meta.data_variants` on DAG start",
   "Add `--variant` argument convention for every Spark job and loader",
   "Document how to add a variant in `docs/variants.md`"],
  ["`meta.data_variants` lists ≥ 5 variants", "Each Spark job accepts `--variant`"])

# ---------- Raw layer
S("ingest_prices", "Ingest: Daily price ingestion to MinIO (two sources)", "raw", 2, "P0", "B", ["contract_raw", "universe", "connectivity"],
  ["Write `ingestion/prices.py` with args `--source --start --end --tickers-file`",
   "Download in batches of ~50 tickers; retry with exponential backoff (3 tries); sleep between batches",
   "Write Parquet to `s3://lake/raw/prices/source=<src>/dt=YYYY-MM-DD/` with `s3fs` (`endpoint_url=http://minio:9000`)",
   "Log failed tickers to `meta.pipeline_runs` and a local CSV",
   "Run for the dev universe, 3 years, from yfinance and Stooq"],
  ["Dev universe in MinIO from both sources, matches raw contract", "Failed-ticker rate < 2% or explained"])

S("ingest_securities", "Ingest: Security master (tickers, sectors, delisted)", "raw", 2, "P0", "B", ["contract_raw"],
  ["Download SEC `company_tickers.json` → `raw/securities/dt=.../`",
   "Fetch SIC code per CIK and map SIC → sector (mapping table in `config/sic_to_sector.csv`)",
   "Add delisted tickers + delist dates from the source chosen in the survey; ingest their price history where available",
   "Keep ticker-change history (needed for SCD2 and the ticker-change scenario)"],
  ["Every dev-universe ticker has a sector", "Delisted tickers with prices present in raw (count documented)"])

S("ingest_actions", "Ingest: Splits and dividends", "raw", 2, "P0", "B", ["contract_raw"],
  ["Pull split and dividend events per ticker → `raw/corporate_actions/`",
   "Spot-check: NVDA 10:1 on 2024-06-10, AAPL 4:1 on 2020-08-31, TSLA 3:1 on 2022-08-25"],
  ["Split table present; 3 spot-checks pass"])

# ---------- Staging
S("spark_clean", "Spark: Cleaning job (types + dedup + quarantine)", "staging", 2, "P0", "B", ["ingest_prices", "contract_staging", "dq_framework"],
  ["Write `spark_jobs/clean_prices.py --variant --date` (or `--start --end`)",
   "Read raw Parquet, cast types per contract, drop exact duplicates on `(ticker, trade_date)`",
   "Rows with null close or non-positive price go to quarantine with a reason (not silently dropped); count them",
   "Write `s3a://lake/processed/prices/variant_id=<id>/` partitioned by `dt`, sorted by `(ticker, trade_date)`, overwrite by partition",
   "Add ≥ 3 DQ checks for this layer"],
  ["Output matches staging contract", "Row counts in/out and quarantined rows logged"])

S("spark_adjust", "Spark: Split adjustment + daily returns (per variant)", "staging", 2, "P0", "B", ["spark_clean", "ingest_actions", "variant_registry"],
  ["Join prices with split events; compute cumulative split factor per ticker (window ordered by date, descending)",
   "`adj_close = close / cumulative_factor` when the variant's profile has `split_adjust=true`; otherwise keep unadjusted (needed for the split scenario)",
   "`ret_1d = adj_close / lag(adj_close) - 1` over `(ticker ORDER BY trade_date)`",
   "Flag |ret_1d| > 40% into `processed/flags/big_moves/` and log each flag as a DQ issue"],
  ["NVDA around 2024-06-10 shows no −90% return in the adjusted variant and does in the raw variant", "Flag file produced"])

S("calendar", "Quality: Trading calendar + gap checks", "meta", 2, "P0", "B", ["dq_framework", "spark_clean"],
  ["Build NYSE trading calendar with `pandas_market_calendars` → `processed/calendar/`",
   "For each ticker, list missing trading days between first and last date",
   "Write check `missing_days_pct < threshold` into the framework; log each gap (ticker, date range) as a DQ issue so impact can be traced"],
  ["Gap counts per ticker in `meta.dq_check_results`"])

# ---------- Warehouse
S("wh_ddl", "Warehouse: DuckDB DDL", "warehouse", 2, "P0", "C", ["contract_wh", "compose_duck_streamlit"],
  ["Write `warehouse/ddl.sql` for all dims and facts per contract (incl. `dim_variant`, `fact_pair_funnel`)",
   "Populate `dim_date` from the trading calendar, `dim_sector` from the SIC mapping, `dim_variant` from `meta.data_variants`",
   "Add `warehouse/init_db.py` that creates `/opt/warehouse/pairlake.duckdb`"],
  ["`python warehouse/init_db.py` runs on a fresh volume without errors"])

S("wh_load_prices", "Warehouse: Idempotent load of fact_daily_price", "warehouse", 3, "P0", "C", ["wh_ddl", "spark_adjust"],
  ["Write `warehouse/load_prices.py --variant --date`",
   "In one transaction: `DELETE FROM fact_daily_price WHERE variant_key = ? AND trade_date = ?` then `INSERT ... SELECT FROM read_parquet(...)`",
   "Resolve `security_key` from `dim_security` (as-of row)",
   "Log rows in/out"],
  ["Loading the same date and variant twice gives identical counts"])

S("wh_scd2", "Warehouse: SCD Type 2 for dim_security + ticker continuity", "warehouse", 3, "P1", "C", ["wh_ddl", "ingest_securities"],
  ["Columns: `security_key, security_id, ticker, cik, name, sector_key, valid_from, valid_to, is_current, delisted_on`",
   "Merge logic: close old row (`valid_to`, `is_current=false`) and insert new row when ticker/name/sector changes",
   "`security_id` stays the same across a ticker change so price history can be stitched (FB → META)",
   "Test with at least one real ticker change (FB → META, 2022-06-09)"],
  ["As-of query for 2022-01-01 returns FB, for 2023-01-01 returns META", "Stitched FB+META history has no break at 2022-06-09"])

# ---------- DAG
S("dag_v1", "Orchestration: Daily DAG v1 (extract → clean → load)", "dag", 3, "P0", "A", ["ingest_prices", "spark_adjust", "wh_load_prices", "dq_framework"],
  ["Create `dags/pairlake_daily.py`, schedule `0 22 * * 1-5`, `catchup=False`",
   "Tasks: `extract` → `validate_schema` → `quality_checks_raw` → `spark_clean_adjust` → `quality_checks_staging` → `load_duckdb` → `update_metadata`",
   "Use `BashOperator` with `spark-submit ... --variant {{ params.variant }} --date {{ ds }}`",
   "`retries=2`, `retry_delay=5min`, task `execution_timeout`",
   "Route DQ results by severity: `block` → raise and skip downstream; `quarantine` / `fix` → continue and log; `warn` → log"],
  ["One manual run moves one day from API to DuckDB", "Run logged in `meta.pipeline_runs` with its variant"])

S("dag_idem", "Orchestration: Idempotency + backfill test", "dag", 3, "P0", "A", ["dag_v1"],
  ["Run `airflow dags test pairlake_daily 2024-06-10` twice",
   "Compare row counts at raw, staging, DuckDB after each run",
   "Run `airflow dags backfill -s 2024-05-01 -e 2024-05-31 pairlake_daily`",
   "Save logs + count table to `experiments/idempotency/`"],
  ["Counts identical after re-run", "Backfill completes with no duplicates"])

S("backfill_full", "Ingest: Full-universe historical backfill", "raw", 3, "P0", "B", ["dag_idem"],
  ["Switch ticker list to full universe (incl. delisted where available)",
   "Run backfill in yearly chunks; monitor memory and failures",
   "Record total rows, Parquet size, runtime in `docs/dataset_sizes.md`"],
  ["Full history in raw + staging + DuckDB", "≥ 1M rows in `fact_daily_price` (course requirement)", "Failure rate documented"])

S("dag_fail", "Orchestration: Failure handling + silent bad-data tests", "dag", 4, "P1", "A", ["dag_v1"],
  ["Scenario 1: API timeout (point to a bad URL) → retries then fail",
   "Scenario 2: corrupt Parquet in raw → schema check fails, downstream skipped",
   "Scenario 3: kill Spark task mid-run → rerun succeeds, no duplicates",
   "Scenario 4 (silent): inject plausible-but-wrong data — a price ×100, a dropped trading day, a duplicated day — the run does NOT crash; show which check catches each one and what action is taken",
   "Write `dq/inject.py` that applies these faults to a copy of raw data so the demo is repeatable",
   "Add `on_failure_callback` that writes status to `meta.pipeline_runs`",
   "Write `docs/failure_handling.md`: scenario / detected? / action / data correct?"],
  ["4 scenarios tested and documented", "`dq/inject.py` reproducible from the README"])

# ---------- Pairs
S("pairs_gen", "Pairs: Pair generation + correlation filter", "pairs", 4, "P0", "D", ["spark_adjust", "contract_curated"],
  ["Self-join securities within the same sector with `ticker_a < ticker_b`",
   "Compute return correlation over a lookback window (e.g. 252 days)",
   "Keep pairs with corr ≥ 0.8 (configurable); write every pair with its stage + reject reason to `curated/pair_funnel/`",
   "Write `s3a://lake/curated/pair_candidates/`; log row count at each step"],
  ["Job completes on dev universe for one variant", "Runtime and counts recorded"])

S("pairs_coint", "Pairs: Cointegration test (Engle-Granger)", "pairs", 4, "P0", "D", ["pairs_gen"],
  ["Build a long table `(variant_id, pair_id, trade_date, price_a, price_b)`",
   "`groupBy('variant_id', 'pair_id').applyInPandas(...)` using `statsmodels.tsa.stattools.coint`",
   "Output `hedge_ratio, coint_pvalue, half_life` per pair per window",
   "Keep pairs with p-value < 0.05 → `curated/pair_stats/`; update `pair_funnel` stage/reason"],
  ["Cointegrated pair list for dev universe", "Results match a manual statsmodels run on 3 pairs"])

S("pairs_funnel", "Pairs: Pair-count funnel per variant", "pairs", 4, "P1", "D", ["pairs_coint"],
  ["Collect counts: all possible pairs → same-sector → correlated → cointegrated → traded",
   "Plot one funnel per variant side by side → `experiments/funnel/`"],
  ["Chart + count table committed"])

S("pairs_signal", "Pairs: Rolling z-score + signals", "pairs", 4, "P0", "D", ["pairs_coint"],
  ["Spread = `price_a - hedge_ratio * price_b`",
   "Rolling mean/std (e.g. 60 days) with Spark window; z = (spread − mean) / std",
   "Rules: z > 2 → SHORT_SPREAD, z < −2 → LONG_SPREAD, |z| < 0.5 → EXIT",
   "Write `curated/signals/`"],
  ["Signals exist for every cointegrated pair"])

S("pairs_backtest", "Pairs: Backtest with parameter grid", "pairs", 4, "P0", "D", ["pairs_signal"],
  ["Simulate positions from signals, daily PnL, cumulative return",
   "Metrics: total return, Sharpe, max drawdown, # trades",
   "Grid: lookback ∈ {30, 60, 90}, entry ∈ {1.5, 2.0, 2.5}, exit ∈ {0, 0.5}",
   "Write `curated/backtest/` (one row per variant × pair × parameter set)"],
  ["Backtest output matches curated contract", "Per-variant metrics table exported (not a top-pairs ranking)"])

S("pairs_variants", "Pairs: Run screening + backtest for every data variant", "pairs", 4, "P0", "D", ["pairs_backtest", "variant_registry"],
  ["Parametrise pair generation → coint → signals → backtest by `--variant`",
   "Run all variants in `config/variants.yml` on the dev universe",
   "Write `experiments/variants/compare.parquet`: for each pair, verdict + metrics in every variant",
   "Flag pairs whose verdict differs across variants (these feed the scenarios)"],
  ["All variants run end-to-end", "List of verdict-flipping pairs committed"])

S("dq_impact", "Quality: Issue → affected pairs impact table", "meta", 4, "P0", "C", ["pairs_coint", "calendar", "variant_registry"],
  ["For every DQ issue (ticker + date range), find pairs that contain that ticker and whose lookback window overlaps the range",
   "Write `meta.dq_issue_impact(issue_id, variant_id, pair_id, stage_affected, verdict_changed)`",
   "Add as a DAG task after pair screening"],
  ["For NVDA's 2024-06-10 split, the table lists every NVDA pair and whether its verdict changed"])

S("wh_load_curated", "Warehouse: Load pair stats, funnel, signals, backtest", "warehouse", 4, "P0", "C", ["pairs_backtest", "wh_ddl"],
  ["Write `warehouse/load_curated.py --variant` (delete-then-insert by variant + run date)",
   "Load `fact_pair_stats`, `fact_pair_funnel`, `fact_signal`, `fact_backtest_result`"],
  ["All four tables populated for every variant; counts match Parquet"])

S("dag_v2", "Orchestration: DAG v2 with pair, impact + variant tasks", "dag", 4, "P0", "A", ["dag_v1", "wh_load_curated", "dq_impact"],
  ["Add `spark_pair_screening` → `spark_signals_backtest` → `dq_impact` → `load_curated` after staging",
   "Add `quality_checks_curated`",
   "Pair screening runs weekly (branch on day of week), signals run daily",
   "Add a manual `pairlake_variants` DAG that fans out one run per variant (used by scenarios and the demo)"],
  ["Full DAG green end-to-end", "`pairlake_variants` runs all variants"])

# ---------- Dashboard
S("dash_summary", "Dashboard: Summary tables refreshed by DAG", "dash", 4, "P0", "D", ["wh_load_curated", "dq_impact"],
  ["Create in `warehouse/summaries.sql`: `summary_variant_compare` (pair × variant verdict + metrics), `summary_issue_impact` (issue → pairs → verdict change), `summary_pair_audit` (pair timeline of issues and stage decisions), `summary_dq_daily`",
   "Add `refresh_summaries` task at the end of the DAG",
   "Measure dashboard query time before/after"],
  ["All dashboard queries read summary tables", "Before/after timing recorded"])

S("dash_pairs", "Dashboard: Pair audit trail page", "dash", 4, "P0", "D", ["dash_summary"],
  ["Pick a pair → show its path through the funnel in every variant (accepted/rejected at which stage, and why)",
   "Timeline of DQ issues that touched either ticker (splits, gaps, quarantined rows, ticker change) and the action taken",
   "Spread / z-score chart only as a supporting view, with issue markers overlaid",
   "Landing view: pairs whose verdict depends on data quality (not a top-pairs ranking)"],
  ["NVDA pair audit shows the split, the fix and the verdict change end-to-end"])

S("dash_dq", "Dashboard: Pipeline run & issue inspector page", "dash", 5, "P0", "A", ["dash_summary", "dag_fail"],
  ["Pipeline run history from `meta.pipeline_runs` (variant, status, duration, rows in/out, rows quarantined)",
   "Issue list: each DQ issue with severity, action taken, and number of affected pairs (click → audit trail)",
   "DQ pass rate per layer per day",
   "Visual of the DAG with the step where each issue was caught"],
  ["Page reads live from `meta` schema", "An injected fault from `dq/inject.py` appears here within one DAG run"])

S("dash_compare", "Dashboard: Before/after variant comparison page", "dash", 5, "P0", "D", ["dash_summary", "pairs_variants"],
  ["Pick two variants (e.g. `yf_raw_survivors` vs. `yf_clean_pit`)",
   "Show side-by-side funnels, aggregate metrics, and the list of pairs that flip verdict",
   "Explain each flip with the DQ issue(s) that caused it (from `summary_issue_impact`)",
   "Preset buttons for each scenario"],
  ["Every scenario can be shown from a preset on this page"])

# ---------- Benchmarks (kept, downgraded)
S("bench_rowcol", "Benchmark: Row store vs. column store", "bench", 5, "P1", "C", ["wh_load_prices", "backfill_full"],
  ["Load the same `fact_daily_price` into PostgreSQL",
   "Pick 5 analytical queries (monthly avg by sector, rolling 20-day avg, top movers, etc.)",
   "Run each 5 times in both engines; record median runtime",
   "Compare on-disk size (`pg_total_relation_size` vs. DuckDB file)"],
  ["Result table + bar chart in `experiments/row_vs_column/`"])

S("bench_partition", "Benchmark: Partition pruning + sort-based skipping", "bench", 5, "P1", "B", ["backfill_full"],
  ["Query one month with and without the `dt` filter; count files read (Spark UI / DuckDB `EXPLAIN ANALYZE`)",
   "Write one copy sorted by `(ticker, trade_date)` and one unsorted",
   "Query one ticker; compare row groups read and runtime"],
  ["Before/after table in `experiments/partitioning/`"])

S("bench_index", "Benchmark: PostgreSQL indexes with EXPLAIN ANALYZE", "bench", 5, "P2", "A", ["bench_rowcol"],
  ["Pick 3 queries (point lookup by ticker+date, range by date, join to dim_security)",
   "Run `EXPLAIN ANALYZE` without indexes",
   "Add B-tree on `(ticker, trade_date)` and on `trade_date`; rerun",
   "Save plans + timings"],
  ["Plans and timing table in `experiments/indexes/`"])

S("bench_skew", "Benchmark: Spark data skew (salting / repartition)", "bench", 5, "P1", "B", ["pairs_gen", "backfill_full"],
  ["Run pair generation on full universe; screenshot Spark UI task-duration distribution",
   "Try `repartition` by sector with size-aware partition count",
   "Try salting the large sectors",
   "Compare total runtime and max/median task time"],
  ["Histogram + runtime table in `experiments/skew/`"])

S("bench_survivor", "Scenario: Survivorship bias (survivors-only vs. point-in-time universe)", "scen", 5, "P0", "D", ["pairs_variants", "ingest_securities"],
  ["Run variant `yf_clean_survivors` (today's tickers only) and `yf_clean_pit` (point-in-time universe incl. delisted)",
   "Compare pairs found, Sharpe, return, # trades; list pairs that only look good because a delisted partner is missing",
   "Show at least one real pair that included a later-delisted stock and what the backtest does at the delist date",
   "If delisted price coverage is partial, quantify it (N of M) and show the result on the covered subset"],
  SCENARIO_DOD, extra_labels=["scenario"])

S("dq_splits", "Quality: Split detection report", "meta", 5, "P1", "B", ["spark_adjust"],
  ["Read big-move flags from staging",
   "Match each flag to the split table",
   "Classify: confirmed split / real market move / data error (incl. splits missing from the split table)",
   "Write `experiments/split_detection/report.md` with counts per class"],
  ["Report committed"])

S("dq_gaps", "Quality: Gap distribution + fill policy", "meta", 5, "P1", "B", ["calendar", "pairs_backtest"],
  ["Plot distribution of missing-day % across tickers",
   "Compare 3 policies — drop, forward-fill, exclude window — on rolling z-score AND on backtest verdicts",
   "Record chosen policy in staging contract and as a variant profile option"],
  ["Chart + decision in `experiments/gaps/`"])

S("bench_join", "Benchmark: Broadcast vs. shuffle join", "bench", 5, "P2", "B", ["spark_adjust"],
  ["Join `processed/prices` to `dim_security` with `spark.sql.autoBroadcastJoinThreshold=-1`",
   "Repeat with `broadcast()` hint",
   "Record runtime and shuffle bytes from Spark UI"],
  ["Table in `experiments/joins/`"])

S("bench_window", "Benchmark: Rolling stats — DuckDB SQL vs. Spark", "bench", 5, "P2", "D", ["pairs_signal"],
  ["Implement 60-day rolling z-score in DuckDB with window functions",
   "Compare values with Spark output (max abs difference)",
   "Compare runtime on the same data"],
  ["Values match within 1e-9", "Timing table in `experiments/window_functions/`"])

S("bench_config", "Benchmark: Resource config per experiment", "bench", 5, "P1", "A", ["bench_skew"],
  ["List Spark driver/executor memory, shuffle partitions, Docker memory limit",
   "State dataset size (rows, GB) used by every experiment and scenario",
   "Write `docs/experiment_config.md`"],
  ["Every experiment and scenario in the report links to its config row"])

# ---------- Scenarios
S("storyline", "Scenario: Demo storyline + visual plan", "scen", 2, "P0", "all", ["proto"],
  ["From the prototype findings, pick the 3–4 strongest scenarios and the order to show them",
   "For each: sketch the one visual that proves it (before/after funnel, issue → pair impact, audit trail) and the narration sentence",
   "Draw the pipeline + decision-flow visual: where each check sits, what action it takes, what it protects downstream",
   "List exactly which tables/columns each visual needs and who produces them; open follow-up issues for gaps",
   "Write `docs/demo_storyline.md`"],
  ["Storyline reviewed by all four members", "Every visual maps to a summary table or experiment output"],
  extra_labels=["scenario"])

S("sc_split", "Scenario: Stock split — unadjusted vs. adjusted prices", "scen", 5, "P0", "B", ["spark_adjust", "dq_splits", "pairs_variants"],
  ["Use NVDA (10:1, 2024-06-10) and at least one other split from the dev universe",
   "Run `yf_raw_survivors` vs. `yf_splitadj_survivors`",
   "Show the fake −90% return, the `price_jump` check that fires, the automatic fix, and the pairs whose correlation / cointegration / signals change",
   "Also show what happens if a split is missing from the split table (detected as unexplained jump → quarantine)"],
  SCENARIO_DOD, extra_labels=["scenario"])

S("sc_source", "Scenario: Data source disagreement (yfinance vs. Stooq)", "scen", 5, "P0", "B", ["pairs_variants", "ingest_prices"],
  ["Reconcile the two sources per ticker/day: missing days, close differences > 0.5%, different adjustment conventions",
   "Add a cross-source reconciliation check to the DQ framework",
   "Run `yf_clean_survivors` vs. `stooq_clean_survivors` and compare pair verdicts"],
  SCENARIO_DOD, extra_labels=["scenario"])

S("sc_gaps", "Scenario: Missing days and corrupted data → pipeline response", "scen", 5, "P0", "A", ["dq_gaps", "dag_fail", "pairs_variants"],
  ["Use `dq/inject.py` to drop trading days, insert a ×100 price and a corrupt file for chosen tickers",
   "Show the DAG run: which task catches each fault, which action is taken (block / quarantine / fill), what is logged",
   "Compare pair verdicts: injected data with checks off vs. injected data with checks on vs. clean baseline"],
  SCENARIO_DOD, extra_labels=["scenario"])

S("sc_ticker", "Scenario: Ticker change (FB → META)", "scen", 5, "P0", "C", ["wh_scd2", "pairs_variants"],
  ["Run with ticker mapping off: FB history and META history are treated as two short, separate series",
   "Run with SCD2-based mapping on: one continuous security",
   "Show how META's pairs (e.g. with GOOGL) differ: missing before 2022-06-09, broken lookback windows, rejected for short history"],
  SCENARIO_DOD, extra_labels=["scenario"])

S("sc_hero", "Scenario: Pair that looks profitable before cleaning but fails after", "scen", 5, "P0", "D", ["sc_split", "sc_source", "sc_gaps", "sc_ticker", "bench_survivor"],
  ["From `pairs_variants` output, pick pairs that rank well on raw data and fail (or lose most of their Sharpe) on fully cleaned point-in-time data",
   "For each, trace the cause back through `meta.dq_issue_impact` (split? gap? delisting? source?)",
   "Build the headline demo: one pair, raw result → each fix applied in turn → final verdict, with the responsible check at each step",
   "Quantify across the universe: % of 'profitable' raw pairs that do not survive cleaning"],
  SCENARIO_DOD, extra_labels=["scenario"])

# ---------- Delivery
S("lineage", "Delivery: Pipeline + decision-flow diagram", "delivery", 6, "P0", "D", ["dag_v2", "storyline"],
  ["Mermaid diagram: source → raw → staging → curated → DuckDB → dashboard, one line per dataset",
   "Overlay every DQ check: where it runs, its severity/action, and the quarantine path",
   "Link each node to its contract",
   "Write `docs/lineage.md`; reuse it as the architecture slide"],
  ["Diagram renders on GitHub", "Used in the presentation"])

S("readme_demo", "Delivery: README + one-command demo", "delivery", 6, "P0", "A", ["dag_v2", "dash_compare", "sc_hero"],
  ["Small demo dataset (e.g. 20 tickers, 3 years) under `demo/` that contains every scenario ticker",
   "`make demo`: start stack, inject faults, run all variants for demo dates, open the comparison page",
   "README: architecture image, setup, demo, scenarios, repo map",
   "Test on a teammate's laptop from a fresh clone"],
  ["Someone outside the team can run the demo from the README"])

S("report", "Delivery: Final report", "delivery", 6, "P0", "all", ["bench_config", "sc_hero"],
  ["Shared: intro, architecture, platform-value scenarios (main section), conclusion",
   "A: orchestration, failure handling, corrupted-data scenario, demo",
   "B: sources, raw + staging, split + source scenarios, partition + skew experiments",
   "C: contracts, variants, DQ framework, impact table, warehouse + SCD2, ticker-change scenario, row-vs-column",
   "D: pair logic, variant runs, survivorship + headline scenarios, dashboard, lineage",
   "Each challenge in the proposal table maps to a section with its evidence"],
  ["Full draft reviewed by all four members"])

S("presentation", "Delivery: Presentation + demo rehearsal", "delivery", 6, "P0", "all", ["report", "readme_demo"],
  ["Slides follow `docs/demo_storyline.md`: problem → pipeline + decision flow → 3–4 scenarios (bad data → detection → handling → changed conclusion) → live demo → benchmarks (short) → lessons",
   "Record a backup demo video in case live demo fails",
   "Two full rehearsals with timing"],
  ["Rehearsal fits the time limit", "Backup video saved"])

# ================================================================ engine
TITLES = {p["key"]: p["title"] for p in PARENTS} | {s["key"]: s["title"] for s in SUBS}
BYKEY = {p["key"]: p for p in PARENTS} | {s["key"]: s for s in SUBS}

def check_spec():
    seen = set()
    for s in SUBS:
        assert s["parent"] in {p["key"] for p in PARENTS}, s["key"]
        for r in s["prereq"]:
            if r not in seen:
                sys.exit(f"Prereq '{r}' of '{s['key']}' must be defined earlier")
        seen.add(s["key"])
check_spec()

def labels_for(item):
    is_sub = "owner" in item
    out = [item["prio"], f"phase-{item['phase']}"]
    if is_sub:
        out += [f"owner:{item['owner']}"] + item["extra"]
    return out

def ref(key, nums):
    return f"#{nums[key]}" if key in nums else TITLES[key]

def parent_body(p, nums):
    subs = [s for s in SUBS if s["parent"] == p["key"]]
    lines = ["## Goal", "", p["goal"], "", "## Sub-issues", ""]
    lines += [f"- [ ] {ref(s['key'], nums)} {s['title']}" for s in subs]
    lines += ["", "## DoD", ""] + [f"- {d}" for d in p["dod"]] + ["", MARKER]
    return "\n".join(lines)

def sub_body(s, nums):
    lines = [f"Parent: {ref(s['parent'], nums)}", "", "## Prereq", ""]
    lines += [f"- {ref(r, nums)} {TITLES[r]}" for r in s["prereq"]] or ["None (first task)"]
    lines += ["", "## Steps", ""] + [f"{i}. {st}" for i, st in enumerate(s["steps"], 1)]
    lines += ["", "## DoD", ""] + [f"- {d}" for d in s["dod"]] + ["", MARKER]
    return "\n".join(lines)

def body_for(item, nums):
    return sub_body(item, nums) if "owner" in item else parent_body(item, nums)

NUMBERS_FILE = "issue_numbers.json"  # written by --migrate / --create with the real numbers

def planned_numbers():
    """Real numbers if a migration already ran; otherwise v1 numbers + next numbers for new keys.
    Note: pull requests share the numbering with issues, so real new numbers may be higher."""
    if os.path.exists(NUMBERS_FILE):
        return json.load(open(NUMBERS_FILE))
    nums = {k: n for k, (n, _) in LEGACY.items()}
    n = max(nums.values()) + 1
    for item in PARENTS + SUBS:
        if item["key"] not in nums:
            nums[item["key"]] = n; n += 1
    return nums

# ---------------------------------------------------------------- gh helpers
DRY = False

def gh(args, input_json=None, mutate=True):
    if DRY and mutate:
        print("[dry-run] gh " + " ".join(args)[:200] + (" <json>" if input_json is not None else ""))
        return ""
    r = subprocess.run(["gh", *args], text=True, capture_output=True,
                       input=json.dumps(input_json) if input_json is not None else None)
    if r.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args)[:160]}\n{r.stderr.strip()}")
    return r.stdout.strip()

def api(method, path, payload=None, mutate=True):
    args = ["api", "-X", method, path]
    if payload is not None:
        args += ["--input", "-"]
    out = gh(args, payload, mutate=mutate)
    return json.loads(out) if out else {}

def repo_path():
    return "repos/{owner}/{repo}"

# ---------------------------------------------------------------- labels & milestones
def sync_labels():
    for name, (color, desc) in LABELS.items():
        gh(["label", "create", name, "--color", color, "--description", desc, "--force"])
    for name in OBSOLETE_LABELS:
        try: gh(["label", "delete", name, "--yes"])
        except RuntimeError: pass

def sync_milestones():
    existing = {m["title"]: m["number"] for m in
                json.loads(gh(["api", f"{repo_path()}/milestones?state=all&per_page=100"], mutate=False))}
    for ph, new in PHASES.items():
        old = OLD_PHASES.get(ph)
        if new in existing:
            continue
        if old and old in existing:
            print(f"rename milestone: {old} -> {new}")
            api("PATCH", f"{repo_path()}/milestones/{existing[old]}", {"title": new})
            existing[new] = existing[old]
        else:
            print(f"create milestone: {new}")
            out = api("POST", f"{repo_path()}/milestones", {"title": new})
            existing[new] = out.get("number", 0)
    return existing

# ---------------------------------------------------------------- modes
def preview():
    nums = planned_numbers()
    new_keys = [k for k in nums if k not in LEGACY]
    out = ["# PairLake — Issue Preview (spec v2)", "",
           f"Existing issues keep their numbers (#1–#{max(n for n, _ in LEGACY.values())}). "
           f"New issues are shown with the numbers they will most likely get ({', '.join('#' + str(nums[k]) for k in new_keys)}); "
           "real numbers may differ if other issues/PRs were opened in the meantime.", ""]
    for ph, name in PHASES.items():
        out += [f"## {name}", ""]
        for item in [i for i in PARENTS + SUBS if i["phase"] == ph]:
            tag = " 🆕" if item["key"] not in LEGACY else ""
            lab = " ".join(f"`{l}`" for l in labels_for(item))
            out += [f"### #{nums[item['key']]} {item['title']}{tag}  {lab}", "",
                    body_for(item, nums).replace(MARKER, "").rstrip(), ""]
    open("ISSUES_PREVIEW.md", "w").write("\n".join(out))
    print(f"Wrote ISSUES_PREVIEW.md ({len(PARENTS)} parents, {len(SUBS)} sub-issues, {len(new_keys)} new)")

MAP_FILE = "Architecture Map.md"
MAP_START, MAP_END = "<!-- BOARD:START -->", "<!-- BOARD:END -->"

def board_map():
    nums = planned_numbers()
    url = f"https://github.com/{os.environ.get('GH_REPO', 'KiraZhang-Keqi/2026-694-PairLake')}/issues/"
    L = lambda k: f"[#{nums[k]}]({url}{nums[k]})"
    lines = [MAP_START, "<!-- generated by `python3 pairlake_issues.py --map` — edit the spec, not this block -->", "",
             "## Owners", "", "| Owner | Role | Sub-issues | Count |", "|---|---|---|---|"]
    for o, desc in OWNERS.items():
        ks = [s["key"] for s in SUBS if s["owner"] == o]
        lines.append(f"| **{o}** | {desc} | {' '.join(L(k) for k in ks)} | {len(ks)} |")
    lines += ["", "## Timeline by owner", "", "| | " + " | ".join(PHASES.values()) + " |",
              "|---|" + "---|" * len(PHASES)]
    for o in OWNERS:
        cells = []
        for ph in PHASES:
            ks = [s for s in SUBS if s["owner"] == o and s["phase"] == ph]
            cells.append("<br>".join(f"{L(s['key'])} {s['title'].split(': ', 1)[-1]} `{s['prio']}`" for s in ks))
        lines.append(f"| **{o}** | " + " | ".join(cells) + " |")
    lines += ["", "## Epics", ""]
    for p in PARENTS:
        lines += [f"### {L(p['key'])} {p['title']} `{p['prio']}`", "", p["goal"], "",
                  "| Sub-issue | Title | Owner | Priority |", "|---|---|---|---|"]
        for s in [s for s in SUBS if s["parent"] == p["key"]]:
            lines.append(f"| {L(s['key'])} | {s['title']} | {s['owner']} | {s['prio']} |")
        lines.append("")
    lines.append(MAP_END)
    block = "\n".join(lines)
    text = open(MAP_FILE).read() if os.path.exists(MAP_FILE) else ""
    if MAP_START in text and MAP_END in text:
        text = text[:text.index(MAP_START)] + block + text[text.index(MAP_END) + len(MAP_END):]
    else:
        text = text.rstrip() + "\n\n" + block + "\n"
    open(MAP_FILE, "w").write(text)
    print(f"Updated the generated block in '{MAP_FILE}'")

def migrate(force, project):
    sync_labels()
    milestones = sync_milestones()

    # 1) verify existing issues
    nums, current = {}, {}
    for key, (n, old_title) in LEGACY.items():
        issue = api("GET", f"{repo_path()}/issues/{n}", mutate=False)
        if issue.get("title") not in (old_title, TITLES[key]) and not force:
            sys.exit(f"#{n} has title '{issue.get('title')}', expected '{old_title}'. "
                     "Issue numbers differ from the spec — fix LEGACY or run with --force.")
        nums[key], current[key] = n, issue

    # 2) find or create new issues (match by title so re-runs don't duplicate)
    open_titles = {}
    for page in range(1, 5):
        batch = api("GET", f"{repo_path()}/issues?state=all&per_page=100&page={page}", mutate=False)
        if not batch: break
        for i in batch:
            if "pull_request" not in i: open_titles[i["title"]] = i
    fake = 900
    for item in PARENTS + SUBS:
        k = item["key"]
        if k in nums: continue
        if item["title"] in open_titles:
            nums[k], current[k] = open_titles[item["title"]]["number"], open_titles[item["title"]]
            continue
        print(f"create: {item['title']}")
        out = api("POST", f"{repo_path()}/issues",
                  {"title": item["title"], "body": "(being created…)", "labels": labels_for(item),
                   "milestone": milestones.get(PHASES[item["phase"]])})
        if DRY:
            nums[k], current[k] = fake, {}; fake += 1
        else:
            nums[k], current[k] = out["number"], out
            if project:
                gh(["project", "item-add", str(project), "--owner", "@me", "--url", out["html_url"]])

    # 3) patch everything that differs
    os.makedirs("backup", exist_ok=True)
    for item in PARENTS + SUBS:
        k, n, cur = item["key"], nums[item["key"]], current[item["key"]]
        cur_labels = [l["name"] for l in cur.get("labels", [])]
        want_labels = [l for l in cur_labels if not MANAGED.match(l)] + labels_for(item)
        want = {"title": item["title"], "body": body_for(item, nums), "labels": want_labels,
                "milestone": milestones.get(PHASES[item["phase"]])}
        have = {"title": cur.get("title"), "body": (cur.get("body") or "").replace("\r\n", "\n"),
                "labels": cur_labels, "milestone": (cur.get("milestone") or {}).get("number")}
        diff = {f: want[f] for f in want
                if (sorted(want[f]) != sorted(have[f]) if f == "labels" else want[f] != have[f])}
        if not diff: continue
        print(f"update #{n}: {', '.join(diff)}")
        if cur.get("body") and "body" in diff and not DRY:
            open(f"backup/issue-{n}.md", "w").write(cur["body"])
        api("PATCH", f"{repo_path()}/issues/{n}", diff)

    # 4) sub-issue links (re-parent moved issues, link new ones)
    child_parent = {}  # child issue number -> current parent number
    for p in PARENTS:
        pn = nums[p["key"]]
        if pn >= 900: continue  # not created yet (dry-run)
        for c in api("GET", f"{repo_path()}/issues/{pn}/sub_issues?per_page=100", mutate=False) or []:
            child_parent[c["number"]] = pn
    for s in SUBS:
        n, parent_n = nums[s["key"]], nums[s["parent"]]
        cur_parent = child_parent.get(n)
        if cur_parent == parent_n:
            continue
        sid = current[s["key"]].get("id")
        if cur_parent:
            print(f"move #{n}: #{cur_parent} -> #{parent_n}")
            api("DELETE", f"{repo_path()}/issues/{cur_parent}/sub_issue", {"sub_issue_id": sid})
        else:
            print(f"link #{n} under #{parent_n}")
        api("POST", f"{repo_path()}/issues/{parent_n}/sub_issues", {"sub_issue_id": sid})
    if not DRY:
        json.dump(nums, open(NUMBERS_FILE, "w"), indent=1)
    print("Done. Bodies of changed issues were backed up to ./backup/")
    print(f"Real issue numbers saved to {NUMBERS_FILE}; now run --map to refresh 'Architecture Map.md'.")

def create(project):
    sync_labels()
    milestones = sync_milestones()
    nums = {}
    for item in PARENTS + SUBS:
        out = api("POST", f"{repo_path()}/issues",
                  {"title": item["title"], "body": "(being created…)", "labels": labels_for(item),
                   "milestone": milestones.get(PHASES[item["phase"]])})
        nums[item["key"]] = out.get("number", len(nums) + 1)
        if project and not DRY:
            gh(["project", "item-add", str(project), "--owner", "@me", "--url", out["html_url"]])
    for item in PARENTS + SUBS:
        api("PATCH", f"{repo_path()}/issues/{nums[item['key']]}", {"body": body_for(item, nums)})
    for s in SUBS:
        if DRY: continue
        sid = api("GET", f"{repo_path()}/issues/{nums[s['key']]}", mutate=False)["id"]
        api("POST", f"{repo_path()}/issues/{nums[s['parent']]}/sub_issues", {"sub_issue_id": sid})
    if not DRY:
        json.dump(nums, open(NUMBERS_FILE, "w"), indent=1)
    print("Done.")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    m = ap.add_mutually_exclusive_group(required=True)
    m.add_argument("--preview", action="store_true")
    m.add_argument("--map", action="store_true")
    m.add_argument("--migrate", action="store_true")
    m.add_argument("--create", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--repo")
    ap.add_argument("--project", type=int)
    a = ap.parse_args()
    if a.repo: os.environ["GH_REPO"] = a.repo
    DRY = a.dry_run
    if a.preview: preview()
    elif a.map: board_map()
    elif a.migrate: migrate(a.force, a.project)
    else: create(a.project)
