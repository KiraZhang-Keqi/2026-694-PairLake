# Experiment and scenario configuration (#51 / #58)

This inventory distinguishes the repository's current configuration from
settings recorded during a particular run. A configured value is not proof
that an earlier experiment used it. Unknown means the relevant artifact
does not establish the value; it is not a default or an estimate.

## Project configuration

| Resource | Evidence | What is known |
|---|---|---|
| Spark master | [Spark session builder](../spark_jobs/common/spark.py) | `SPARK_MASTER`, default `local[*]` in code; the Airflow containers set `local[2]` (`infra/docker-compose.yml`, override in `infra/.env`); effective value for historical runs is unknown unless recorded |
| Spark driver memory | [Spark session builder](../spark_jobs/common/spark.py) | `SPARK_DRIVER_MEMORY`, default `2g`; the inspected local environment sets `2g`. Historical effective values are unknown unless recorded |
| Spark executor memory | [Spark session builder](../spark_jobs/common/spark.py) | Not set by the shared builder; effective value is unknown |
| Spark shuffle partitions | [Spark session builder](../spark_jobs/common/spark.py) | Not set by the shared builder; effective value is unknown. Several tests explicitly set `2`, which is not evidence for experiment runs |
| Docker scheduler memory | [Compose file](../infra/docker-compose.yml) | `AIRFLOW_MEM_LIMIT`, default `4g`; the inspected local environment sets `4g`. Historical effective limits are unknown unless recorded |
| Docker PostgreSQL memory | [Compose file](../infra/docker-compose.yml) | No explicit `mem_limit` in that service. The effective host/VM/container limit for historical runs is unknown |
| Other Docker services | [Compose file](../infra/docker-compose.yml) | No explicit `mem_limit` on the other listed services; effective limits are unknown |

PostgreSQL and DuckDB are separate processes: DuckDB runs in the Airflow
container for the row-vs-column benchmark; PostgreSQL runs in its own
container. The scheduler limit is not a PostgreSQL container limit.

## Experiments

Sizes below refer to the dataset or storage representation stated in each
row. GB means decimal billions of bytes. Counts from different layers,
variants or runs must not be added as if they were distinct observations.

| Experiment / evidence | Rows | Size (GB) | Source and run configuration |
|---|---:|---:|---|
| [Row vs. column #49](../experiments/row_vs_column/README.md) | 10,436,000 fact rows | PostgreSQL fact heap + indexes: 1.6449; DuckDB file: 0.5088 | Synthetic; [measured environment](../experiments/row_vs_column/results/env.json): PostgreSQL 16.15, `shared_buffers` 128MB, `work_mem` 4MB, 2 workers per gather, 14 CPUs, DuckDB 2.0.0. Spark N/A; historical Docker limits unknown |
| [Indexes #51](../experiments/indexes/README.md) | 521,000 fact rows; 500 securities; 521 trading days; 2 variants | PostgreSQL fact heap: 65.67 MB; indexes: 34.27 MB; total: 99.98 MB (~0.100 GB) | **Corrected synthetic run** (2026-12-03). [Measured environment](../experiments/indexes/results/corrected_run_full/env.json): PostgreSQL 16.15, `shared_buffers` 128MB, `work_mem` 4MB, 2 workers per gather, 8 CPUs (benchmark client). Queries use proper warehouse schema and calendar-day logic. B-tree indexes on `(security_key, date_key)` and `(date_key)`. Speedups: Q1 1.01×, Q2 6.47×, Q3 1.87×. Spark N/A; Docker memory limit unknown. Historical run (before corrections) archived in [results/](../experiments/indexes/results/) for reference only |
| [Idempotency / backfill #36](../experiments/idempotency/README.md) | Varies by date and layer; see [counts](../experiments/idempotency/counts.csv) (e.g. 187 raw and 186 staging/warehouse rows on 2024-06-10) | Unknown | Historical pipeline evidence; run-specific Spark and Docker settings unknown |
| [Failure handling #38](../experiments/failure_handling/README.md) | Fault tests vary; interrupted-Spark recovery records 1 synthetic staging row | Unknown | Isolated fault/recovery evidence; run-specific Spark and Docker settings unknown |
| [Source survey #18](sources.md) | Varies by survey; see [survey script](../experiments/source_survey/survey.py) and source report | Unknown | Source samples, not a single warehouse dataset; Spark and Docker settings for the recorded surveys unknown |
| [Prototype #66](../prototype/FINDINGS.md) | Price row count unknown; 20 tickers, 37 pairs | Unknown | yfinance 2019-01-02 to 2026-09-30; runtime resource settings unknown |
| Partitioning, skew and joins [#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50)/[#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52)/[#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) | Unknown | Unknown | Run-specific configuration and results not established by the available artifacts |
| [Rolling statistics #57](../experiments/window_functions/README.md) | 116,765 spread rows (production) and 5,823,431 (all same-sector pairs of one variant) | Unknown | Warehouse snapshot `data-2026-12-04`; [measured environment](../experiments/window_functions/results/env.json): Spark 3.5.9 `local[4]`, driver 2g, 200 shuffle partitions, AQE on; DuckDB 1.5.6, 4 threads; 8 CPUs visible; 5 timed runs after one warm-up |

The [dataset-size reference](dataset_sizes.md) records 136,613 dev-universe
price rows and 3.6 MB (approximately 0.0036 GB) raw Parquet, and estimates
approximately 11.2 million rows and 260–300 MB for the full universe. These
are reference dataset measurements/estimates, **not** evidence that any
particular experiment or scenario used those sizes.

## Scenarios

The six scenario definitions and their before/after variants are in
[scenarios.yml](../config/scenarios.yml). The definitions alone do not record
dataset sizes or effective runtime resources. No per-scenario row count,
GB size, Spark driver/executor memory, shuffle partition count, or Docker
limit is verified for these scenario runs.

| Scenario | Before → after variant | Rows | Size (GB) | Run resources |
|---|---|---:|---:|---|
| [Split #72](../config/scenarios.yml#L9) | `yf_raw_survivors` → `yf_splitadj_survivors` | Unknown | Unknown | Unknown |
| [Ticker change #75](../config/scenarios.yml#L17) | `yf_splitadj_survivors` → `yf_clean_survivors` | Unknown | Unknown | Unknown |
| [Gaps #74](../config/scenarios.yml#L25) | `yf_splitadj_survivors` → `yf_clean_survivors` | Unknown | Unknown | Unknown |
| [Survivorship #53](../config/scenarios.yml#L33) | `yf_clean_survivors` → `yf_clean_pit` | Unknown | Unknown | Unknown |
| [Source disagreement #73](../config/scenarios.yml#L41) | `tiingo_clean_survivors` → `yf_clean_survivors` | Unknown | Unknown | Unknown |
| [Headline #76](../config/scenarios.yml#L49) | `yf_raw_survivors` → `yf_clean_pit` | Unknown | Unknown | Unknown |

The [demo storyline](demo_storyline.md) includes prototype examples; it does
not establish the resource configuration for a later scenario run.

## Recording future runs

For each experiment or scenario, record the run identifier, data source,
variant, row count and measured size in GB with its storage representation.
Capture effective Spark driver and executor memory, shuffle partitions, and
container limits from the actual run; use N/A for components not used and
unknown where evidence is unavailable. Link the resulting evidence to the
appropriate row above. Do not copy current defaults into historical runs.
