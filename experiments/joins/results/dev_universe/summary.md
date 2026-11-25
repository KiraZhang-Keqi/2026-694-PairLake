# Broadcast vs. shuffle join (#56)

| Dataset | Strategy | Join operator | Median (s) | Min-max (s) | Shuffle write (MB) | Shuffle records | Stages | Tasks | Disk spill (MB) |
|---|---|---|---:|---|---:|---:|---:|---:|---:|
| staging (543,387 x 191) | shuffle | SortMergeJoin | 12.68 | 11.14-13.13 | 37.30 | 543,578 | 3 | 105 | 0.0 |
| staging (543,387 x 191) | broadcast | BroadcastHashJoin | 6.85 | 4.36-8.73 | 0.00 | 0 | 2 | 96 | 0.0 |
| staging (543,387 x 191) | auto | BroadcastHashJoin | 5.66 | 4.82-6.03 | 0.00 | 0 | 2 | 96 | 0.0 |
| scaled x20 (10,867,740 x 3,820) | shuffle | SortMergeJoin | 46.32 | 28.74-63.93 | 741.06 | 10,871,560 | 3 | 22 | 251.9 |
| scaled x20 (10,867,740 x 3,820) | broadcast | BroadcastHashJoin | 9.01 | 4.20-14.18 | 0.00 | 0 | 2 | 9 | 0.0 |
| scaled x20 (10,867,740 x 3,820) | auto | BroadcastHashJoin | 5.39 | 4.07-6.15 | 0.00 | 0 | 2 | 9 | 0.0 |
