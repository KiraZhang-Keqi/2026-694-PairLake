# Gap distribution + fill policy (#55) — results

## Missing trading days per ticker, 2022-2024

| variant_id             |   tickers |   with_gaps |   missing_days |   filled_rows |   max_missing_pct |   p99_missing_pct |
|:-----------------------|----------:|------------:|---------------:|--------------:|------------------:|------------------:|
| tiingo_clean_pit       |       190 |           1 |            112 |             1 |            14.874 |             0     |
| tiingo_clean_survivors |       187 |           1 |            112 |             1 |            14.874 |             0     |
| yf_clean_pit           |      1160 |          40 |             79 |            75 |             0.797 |             0.266 |
| yf_clean_survivors     |      1159 |          40 |             79 |            75 |             0.797 |             0.266 |
| yf_raw_survivors       |      1159 |           0 |              0 |             0 |             0     |             0     |
| yf_splitadj_survivors  |      1159 |           0 |              0 |             0 |             0     |             0     |

## Logged `missing_days` issues by length (trading days)

| variant_id             | action   |   gap_days |   issues |
|:-----------------------|:---------|-----------:|---------:|
| tiingo_clean_pit       | fix      |          1 |       13 |
| tiingo_clean_pit       | warn     |        111 |        1 |
| tiingo_clean_survivors | fix      |          1 |       10 |
| tiingo_clean_survivors | warn     |        111 |        1 |
| yf_clean_pit           | fix      |          1 |      180 |
| yf_clean_pit           | warn     |          2 |        5 |
| yf_clean_pit           | warn     |          4 |        1 |
| yf_clean_survivors     | fix      |          1 |      177 |
| yf_clean_survivors     | warn     |          2 |        5 |
| yf_clean_survivors     | warn     |          4 |        1 |
| yf_raw_survivors       | warn     |          4 |      187 |
| nan                    | warn     |          1 |        1 |
| nan                    | warn     |          3 |        1 |

## Policies on injected gaps (seed 55)

|   rate | policy   |   pairs |   traded_truth |   traded |   verdict_changes |   lost_trades |   new_trades |   excluded |   mean_abs_dz |   max_abs_dz |   z_null_days |   position_days_changed |
|-------:|:---------|--------:|---------------:|---------:|------------------:|--------------:|-------------:|-----------:|--------------:|-------------:|--------------:|------------------------:|
|   0.01 | drop     |     160 |             26 |       21 |                31 |             6 |            1 |          0 |        0.0329 |       0.7347 |             0 |                     164 |
|   0.01 | ffill    |     160 |             26 |       18 |                54 |             9 |            1 |          0 |        0.0281 |       2.0094 |             0 |                      69 |
|   0.01 | exclude  |     160 |             26 |       21 |                36 |             6 |            1 |          0 |        0.0054 |       0.0636 |          2377 |                    1269 |
|   0.03 | drop     |     160 |             26 |       15 |                62 |            11 |            0 |          0 |        0.0873 |       1.0787 |             0 |                     243 |
|   0.03 | ffill    |     160 |             26 |        7 |               110 |            20 |            1 |          0 |        0.0762 |       4.81   |             0 |                      63 |
|   0.03 | exclude  |     160 |             26 |       15 |                69 |            11 |            0 |          0 |        0.0071 |       0.0398 |          3251 |                    1515 |
|   0.05 | drop     |     160 |             26 |       10 |               100 |            17 |            1 |          0 |        0.1065 |       0.8407 |             0 |                     205 |
|   0.05 | ffill    |     160 |             26 |        3 |               143 |            23 |            0 |          0 |        0.0628 |       2.4967 |             0 |                      38 |
|   0.05 | exclude  |     160 |             26 |        1 |               147 |            25 |            0 |        130 |        0.0226 |       0.0321 |           213 |                      58 |
