# Results: row store vs. column store (#49)

10,436,000 rows of `fact_daily_price` (synthetic; 2,000 securities × 2 variants), median of 5 warm runs. Run 2026-11-20T19:52:31+00:00, PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) vs. DuckDB 2.0.0, 14 CPUs.

![Median query time](chart.svg)

| Query | PostgreSQL (ms) | DuckDB (ms) | Speed-up |
|---|---:|---:|---:|
| Q1 Monthly avg close by sector | 543.9 | 9.5 | 57.1× |
| Q2 Rolling 20-day average | 3,993.8 | 81.2 | 49.2× |
| Q3 Top 20 daily movers in a year | 270.2 | 4.8 | 56.6× |
| Q4 Annualized volatility per stock-year | 458.6 | 12.2 | 37.7× |
| Q5 Pair return correlation, one sector-year | 871.4 | 13.2 | 66.2× |
| C1 Control: one stock's full history (point lookup) | 1.0 | 0.6 | 1.5× |

| On disk | PostgreSQL | DuckDB |
|---|---:|---:|
| fact_daily_price heap | 1,254 MB | |
| fact_daily_price primary-key index | 314 MB | |
| dimensions | 0.4 MB | |
| **total** | **1,569 MB** | **485 MB** (whole file) |
| ratio | 3.2× | 1.0× |

Load: DuckDB build 1.7 s; PostgreSQL COPY + primary key + VACUUM ANALYZE 68.4 s.
