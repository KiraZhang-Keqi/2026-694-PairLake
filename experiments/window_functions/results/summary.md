# Rolling z-score: DuckDB SQL vs. Spark (#57)

| Workload | Rows | Series | Engine | Median s | Min s | Max s |
|---|---:|---:|---|---:|---:|---:|
| traded | 116,765 | 155 | duckdb | 0.092 | 0.082 | 0.095 |
| traded | 116,765 | 155 | spark | 1.422 | 1.286 | 1.557 |
| screened | 5,823,431 | 7,984 | duckdb | 4.302 | 3.879 | 4.584 |
| screened | 5,823,431 | 7,984 | spark | 45.191 | 44.277 | 46.296 |

| Comparison | Lookback | Rows | Matched | Null mismatch | Max \|diff\| |
|---|---|---:|---:|---:|---:|
| DuckDB vs. fact_signal (Spark job) | 30 | 234,360 | 234,360 | 0 | 2.094e-13 |
| DuckDB vs. fact_signal (Spark job) | 60 | 234,360 | 234,360 | 0 | 1.992e-13 |
| DuckDB vs. fact_signal (Spark job) | 90 | 234,360 | 234,360 | 0 | 2.687e-13 |
| DuckDB vs. Spark, screened | all | 17,470,293 | 17,470,293 | 0 | 1.936e-13 |
