# Rolling statistics: DuckDB SQL vs. Spark (#57)

**Question.** The pair signals need a rolling mean and standard deviation of every pair's spread (the z-score).
The production job computes them with Spark window functions. Could plain DuckDB SQL do the same, with the same
values, and how fast?

**Answer.** Yes on both counts. DuckDB's `ROWS BETWEEN n PRECEDING AND CURRENT ROW` window gives the same z-scores as
the Spark job **to within 2.7 × 10⁻¹³** (DoD: 1 × 10⁻⁹) on all 703,080 z-scores of the production run and on
17.5 million z-scores of a 50× larger workload, with no row where one engine returns a value and the other a null.
On the same input, same container and the same 4 cores, DuckDB is **~15× faster** on the production workload
(0.09 s vs. 1.4 s) and **~10× faster** on the large one (4.3 s vs. 45 s). For data that fits one machine, the
window computation does not need Spark; Spark's value in this project is the per-variant pipeline around it
(reading the lake, joins, the parameter grid), not the window arithmetic.

## Definition (identical in both engines)

From `spark_jobs/pair_signals.py`: spread = log(price_a) − hedge_ratio · log(price_b) on the days both legs have a
price; over the last `lookback` rows of each (variant, pair) series: mean, **sample** standard deviation, null until
the window is full (count = lookback); z = (spread − mean) / std, null when std = 0. Lookbacks 30, 60, 90.

```sql
SELECT variant_id, pair_id, trade_date,
       CASE WHEN n = 60 AND sd > 0 THEN (spread - mu) / sd END AS zscore
FROM (SELECT *,
             count(spread)        OVER w AS n,
             avg(spread)          OVER w AS mu,
             stddev_samp(spread)  OVER w AS sd
      FROM spreads
      WINDOW w AS (PARTITION BY variant_id, pair_id ORDER BY trade_date
                   ROWS BETWEEN 59 PRECEDING AND CURRENT ROW));
```

## Validation (`results/validation.csv`)

| Comparison | Lookback | Rows | Only one side null | Max \|difference\| |
|---|---|---:|---:|---:|
| DuckDB vs. `fact_signal` (the Spark job's output) | 30 | 234,360 | 0 | 2.09e-13 |
| | 60 | 234,360 | 0 | 1.99e-13 |
| | 90 | 234,360 | 0 | 2.69e-13 |
| DuckDB vs. Spark, `screened` workload | 30, 60, 90 | 17,470,293 | 0 | 1.94e-13 |

The production run (`pair_variants.py` without `--warmup-from-formation`) started each window at the test start, so
its first `lookback − 1` test days are null; the validation feeds DuckDB the same test-window prices. With formation
prices as warm-up (a first run of this script) the values agree as well, but DuckDB then also fills those first days:
155 series × (lookback − 1) days × 6 parameter sets, exactly the rows that differed.

## Timing (`results/results.csv`, `env.json`)

Both engines read the same Parquet file in the `airflow-scheduler` container (Spark 3.5.9 `local[4]`, driver 2 GB,
AQE on, 200 shuffle partitions; DuckDB 1.5.6 limited to 4 threads), compute z for the three lookbacks and aggregate
(count, sum) so every window is evaluated. One warm-up, 5 timed runs, median.

| Workload | Rows | Series | DuckDB median (min–max) | Spark median (min–max) | Ratio |
|---|---:|---:|---:|---:|---:|
| `traded`: cointegrated pairs of all 6 variants, 2022–24 (the production workload) | 116,765 | 155 | 0.092 s (0.082–0.095) | 1.42 s (1.29–1.56) | 15× |
| `screened`: every same-sector pair of `yf_clean_pit`, hedge ratio 1 | 5,823,431 | 7,984 | 4.30 s (3.88–4.58) | 45.2 s (44.3–46.3) | 10× |

A first full run on the same machine gave 0.145 s / 1.27 s and 6.66 s / 37.3 s (ratios 9× and 6×): the order of
magnitude is stable, the exact ratio depends on what else the laptop is doing.

![Runtime](results/chart.svg)

**Why.** Spark's window operator sorts and shuffles each partition through the JVM with per-task overhead (200
shuffle partitions for 7,984 series); DuckDB evaluates the window with a segment tree over a sorted, vectorised
column in one process. Spark would catch up only when the data no longer fits one machine, which the full universe
(~11 million price rows, docs/dataset_sizes.md) does not reach.

## Independent synthetic comparison

The separate [`bench_synthetic.py`](bench_synthetic.py) compares both engines on the same deterministic synthetic
input: 8,000 rows, 16 pairs, 500 dates per pair, and a 60-observation window. Its original
[`timings.csv`](timings.csv) records a single local run per engine, including result materialization but excluding
Spark startup and input creation. The recorded Spark and DuckDB times were 4.947150 s and 0.057159 s; maximum
absolute differences for mean, sample standard deviation and z-score were 3.33066907388e-16,
2.22044604925e-16 and 1.7763568394e-15, respectively, all below 1e-9. These synthetic single-run timings are
illustrative and are not directly comparable with the repeated real-data timings above.

## Reproduce

```bash
make bench-window      # = docker compose ... exec -T airflow-scheduler python experiments/window_functions/bench.py
```

About 6 minutes. Data: team snapshot `data-2026-12-04`.
The warehouse benchmark replaces its `BENCH_TMP` directory and its output files; use a new, dedicated temporary
directory and output directory, and do not point either at existing data.

The synthetic comparison runs separately with `python experiments/window_functions/bench_synthetic.py`. It rewrites
`timings.csv` and creates `synthetic_summary.md` next to the script; preserve the recorded evidence before rerunning.
