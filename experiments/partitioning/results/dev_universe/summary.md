# Partition pruning and sorting (#50)

| Part | Layout / filter | Files read | GET requests | Data received (MiB) | Row groups read | Median (ms) | Min-max (ms) |
|---|---|---:|---:|---:|---:|---:|---|
| A month | with dt filter | 19 | 21 | 0.52 |  | 57 | 39-112 |
| A month | without dt filter | 753 | 754 | 10.70 |  | 476 | 335-563 |
| A one ticker | dt-partitioned files | 753 | 754 | 10.70 |  | 345 | 246-361 |
| B one ticker | sorted (ticker, trade_date) | 1 | 3 | 2.70 | 1 of 34 | 19 | 13-43 |
| B one ticker | by date (trade_date, ticker) | 1 | 77 | 89.30 | 34 of 34 | 116 | 86-194 |
| B one ticker | unsorted (random) | 1 | 80 | 91.30 | 34 of 34 | 169 | 98-229 |
