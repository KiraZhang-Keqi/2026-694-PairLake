# Broadcast vs. shuffle join (#56)

| Dataset | Strategy | Join operator | Median (s) | Min-max (s) | Shuffle write (MB) | Shuffle records | Stages | Tasks | Disk spill (MB) |
|---|---|---|---:|---|---:|---:|---:|---:|---:|
| staging (5,855,152 x 1,200) | shuffle | SortMergeJoin | 36.44 | 34.18-37.50 | 346.87 | 5,856,352 | 3 | 215 | 0.0 |
| staging (5,855,152 x 1,200) | broadcast | BroadcastHashJoin | 21.87 | 16.45-23.70 | 0.00 | 0 | 2 | 206 | 0.0 |
| staging (5,855,152 x 1,200) | auto | BroadcastHashJoin | 17.03 | 9.11-21.89 | 0.00 | 0 | 2 | 206 | 0.0 |
| scaled x2 (11,710,304 x 2,400) | shuffle | SortMergeJoin | 48.90 | 39.86-50.56 | 774.36 | 11,712,704 | 3 | 22 | 386.3 |
| scaled x2 (11,710,304 x 2,400) | broadcast | BroadcastHashJoin | 11.73 | 6.82-15.12 | 0.00 | 0 | 2 | 9 | 0.0 |
| scaled x2 (11,710,304 x 2,400) | auto | BroadcastHashJoin | 9.91 | 6.73-14.19 | 0.00 | 0 | 2 | 9 | 0.0 |
