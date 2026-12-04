# PostgreSQL index benchmark

Source: synthetic; rows: 26,100; schema: `index_bench_bedcb9bd6d164d54ab9ae63eb5eb0cc8`.
Selected variant: (synthetic) (key 1); rows: 26,100; dates: 2023-01-02 to 2024-01-01.
PostgreSQL fact storage after indexing: 5324800 bytes.
Baseline retains the warehouse primary key; the second phase adds secondary indexes
on `(security_key, date_key)` and `(date_key)`, not `(ticker, trade_date)`.

| Query | Baseline ms | Indexed ms | Speedup |
|---|---:|---:|---:|
| Q1_point | 0.92 | 0.95 | 0.97x |
| Q2_range | 3.09 | 1.86 | 1.66x |
| Q3_join | 9.85 | 8.1 | 1.22x |

## Q1_point
```sql
SELECT f.variant_key, d.date, s.ticker, f.close
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            WHERE f.variant_key = 1 AND f.date_key = 20230102 AND s.ticker = 'S00001'
              AND d.date BETWEEN s.valid_from AND s.valid_to
```

## Q2_range
```sql
SELECT security_key, sum(volume) AS total_vol, avg(close) AS avg_close
            FROM fact_daily_price WHERE variant_key = 1 AND date_key BETWEEN 20230102 AND 20230131
            GROUP BY security_key ORDER BY total_vol DESC LIMIT 20
```

## Q3_join
```sql
SELECT d.date, s.ticker, f.close, x.sector_name
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            LEFT JOIN dim_sector x ON x.sector_key = s.sector_key
            WHERE f.variant_key = 1 AND f.date_key BETWEEN 20230102 AND 20230302
              AND d.date BETWEEN s.valid_from AND s.valid_to
            ORDER BY d.date, s.ticker LIMIT 1000
```
