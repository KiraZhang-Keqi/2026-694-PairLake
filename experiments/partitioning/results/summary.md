# Partition pruning and sorting (#50)

| Part | Layout / filter | Files read | GET requests | Data received (MiB) | Row groups read | Median (ms) | Min-max (ms) |
|---|---|---:|---:|---:|---:|---:|---|
| A month | with dt filter | 19 | 41 | 0.89 |  | 207 | 79-243 |
| A month | without dt filter | 1258 | 1298 | 20.20 |  | 632 | 560-716 |
| A one ticker | dt-partitioned files | 1258 | 3776 | 38.60 |  | 1144 | 975-1292 |
| B one ticker | sorted (ticker, trade_date) | 1 | 3 | 2.60 | 1 of 35 | 13 | 11-32 |
| B one ticker | by date (trade_date, ticker) | 1 | 79 | 88.40 | 35 of 35 | 91 | 86-346 |
| B one ticker | unsorted (random) | 1 | 89 | 60.10 | 35 of 35 | 99 | 56-146 |
