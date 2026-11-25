# Historical synthetic PostgreSQL index benchmark results (#51)

**Historical evidence only:** These measurements predate the corrected
benchmark. Q1 was a security-key/date-key range, not a logical ticker/date
point lookup. Q3 used the invalid upper key `20220153`, so its integer
comparison includes valid January keys but not the intended 50-day window.
The benchmark has not yet been rerun with corrected queries. The baseline
retained the primary-key indexes.

**Run:** 2026-11-25T20:12:39+00:00 | **Data:** 521,000 rows (500 securities × 521 dates)
**Environment:** PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2)

## Summary

Three query patterns were executed on a synthetic PostgreSQL copy of
`fact_daily_price`, before and after adding B-tree indexes on
`(security_key, date_key)` and `(date_key)`. No literal
`(ticker, trade_date)` index was created.

| Query | Description | No Index (ms) | With Index (ms) | Speed-up |
|---|---|---:|---:|---:|
| Q1_point | Security-key and date-key range | 84.5 | 5.9 | 14.27× |
| Q2_range | Date-key range aggregation | 68.8 | 20.8 | 3.31× |
| Q3_join | Join: find prices and security names for a date range | 104.9 | 4.4 | 23.89× |

## Configuration

- PostgreSQL: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2)
- shared_buffers: 128MB
- work_mem: 4MB
- max_parallel_workers_per_gather: 2
- CPU: 8 cores
- Load time: 11.8s

## Queries Tested

### Q1_point: Point lookup by security and date range
```sql
SELECT date_key, close FROM bench.fact_daily_price 
            WHERE security_key = 1 AND date_key BETWEEN 20220103 AND 20220603
            ORDER BY date_key
```

### Q2_range: Date range aggregation
```sql
SELECT security_key, sum(volume) as total_vol, avg(close) as avg_close
            FROM bench.fact_daily_price 
            WHERE date_key BETWEEN 20220103 AND 20220128
            GROUP BY security_key
            ORDER BY total_vol DESC
            LIMIT 20
```

### Q3_join: Join with security dimension
```sql
SELECT f.date_key, s.ticker, f.close, s.sector
            FROM bench.fact_daily_price f
            JOIN bench.dim_security s ON s.security_key = f.security_key
            WHERE f.date_key BETWEEN 20220103 AND 20220153
            ORDER BY f.date_key, s.ticker
            LIMIT 1000
```

## Execution Plans

Full execution plans (JSON format with ANALYZE, BUFFERS) are saved in:
- `plans_no_index.json` — plans without indexes
- `plans_with_index.json` — plans with indexes

## Methodology

- 2 timed runs per query, median reported
- Warm-up run before timing (not included)
- Data source: synthetic (500 securities × 521 weekdays × 2 variants)
- Timings are client-side medians; the JSON plans have separate execution times
- Load time: 11.8s

## Indexes Created

```sql
CREATE INDEX idx_fact_daily_price_ticker_date
    ON bench.fact_daily_price (security_key, date_key);

CREATE INDEX idx_fact_daily_price_date
    ON bench.fact_daily_price (date_key);
```