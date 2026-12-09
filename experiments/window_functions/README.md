# Rolling window benchmark — issue #57

The same deterministic synthetic spread dataset (8,000 rows,
16 pairs, 500 observations per pair) was evaluated using
Spark and DuckDB.

Both implementations use a 60-observation trailing window including
the current row, with sample standard deviation (`stddev_samp`).
Statistics are null until all 60 observations are present; z-score
is null if the rolling standard deviation is zero.

| Metric | Result |
|---|---:|
| Spark seconds | 4.947150 |
| DuckDB seconds | 0.057159 |
| Maximum absolute mean difference | 3.33066907388e-16 |
| Maximum absolute std difference | 2.22044604925e-16 |
| Maximum absolute z-score difference | 1.7763568394e-15 |
| Required tolerance | 1e-9 |
| Pass | True |

Run with `python experiments/window_functions/bench.py`.

Timings are one local execution per engine, including result
materialization but excluding Spark session startup and initial input
creation. They are illustrative, not statistically robust performance
measurements. The input is synthetic, not restored market data.
