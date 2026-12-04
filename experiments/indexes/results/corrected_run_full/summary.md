# PostgreSQL index benchmark

Source: synthetic; rows: 521,000; schema: `index_bench_8d392724b4f54cf1b67d0d61713d0de1`.
Selected variant: (synthetic) (key 1); rows: 260,500; dates: 2022-01-03 to 2024-01-01.
PostgreSQL fact storage after indexing: 99975168 bytes.
Baseline retains the warehouse primary key; the second phase adds secondary indexes
on `(security_key, date_key)` and `(date_key)`, not `(ticker, trade_date)`.

| Query | Baseline ms | Indexed ms | Speedup |
|---|---:|---:|---:|
| Q1_point | 0.9 | 0.89 | 1.01x |
| Q2_range | 29.32 | 4.53 | 6.47x |
| Q3_join | 33.79 | 18.06 | 1.87x |

## Q1_point
```sql
SELECT f.variant_key, d.date, s.ticker, f.close
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            WHERE f.variant_key = 1 AND f.date_key = 20220103 AND s.ticker = 'S00001'
              AND d.date BETWEEN s.valid_from AND s.valid_to
```

## Q2_range
```sql
SELECT security_key, sum(volume) AS total_vol, avg(close) AS avg_close
            FROM fact_daily_price WHERE variant_key = 1 AND date_key BETWEEN 20220103 AND 20220201
            GROUP BY security_key ORDER BY total_vol DESC LIMIT 20
```

## Q3_join
```sql
SELECT d.date, s.ticker, f.close, x.sector_name
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            LEFT JOIN dim_sector x ON x.sector_key = s.sector_key
            WHERE f.variant_key = 1 AND f.date_key BETWEEN 20220103 AND 20220303
              AND d.date BETWEEN s.valid_from AND s.valid_to
            ORDER BY d.date, s.ticker LIMIT 1000
```
