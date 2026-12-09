# Runtime and counts of one pair run (#39, #42)

One full `pair_variants` run for a single variant on the dev universe, measured 2026-12-09 at commit `c91ca7a`.

```bash
spark-submit spark_jobs/pair_variants.py --variant yf_clean_survivors \
  --formation-start 2022-01-03 --formation-end 2023-12-29 \
  --test-start 2024-01-02 --test-end 2024-12-31 \
  --sector-csv config/universe_dev.csv --unmapped-ticker-policy permissive \
  --prices-root s3a://lake/tmp/pairs_dev/prices --curated-root s3a://lake/tmp/bench_pairs/curated
```

Environment: Airflow scheduler container, Spark 3.5.9 `local[4]` (8 CPUs visible), MinIO as S3. Output written to a
tmp prefix and deleted afterwards, so the production curated layer was not touched.

| Metric | Value |
|---|---:|
| Wall-clock time (spark-submit start → exit, includes JVM start-up) | **365 s (~6 min)** |
| Exit code | 0 |
| Same-sector pairs screened (`pair_funnel` rows) | 7,974 |
| → rejected at same_sector stage (correlation < 0.8 or < 250 obs) | 7,814 |
| → correlated, not cointegrated | 134 |
| → cointegrated and traded | 26 |
| `pair_stats` rows (cointegrated pairs) | 26 |
| `backtest` rows (26 pairs × 18 parameter sets) | 468 |
| `signals` rows (26 × 18 × 252 test days) | 117,936 |
| Variant comparisons (7,974 pairs × 18 parameter sets) | 143,532 |
| Verdict-flip rows (single variant, so none expected) | 0 |
| Parquet files written | 586 |

The counts equal the `yf_clean_survivors` row of the funnel table in [README.md](README.md) (7,974 → 160 → 26 → 26),
so the warehouse numbers are reproducible from a fresh run.

**Scale estimate.** Running all six variants one after another would take about 6 × 6 min ≈ 36 min on this machine.
This is an extrapolation; per-stage timings were not measured. For comparison, the rolling z-score step alone takes
1.4 s in Spark and 0.09 s in DuckDB on the production workload ([../window_functions/](../window_functions/README.md)).
