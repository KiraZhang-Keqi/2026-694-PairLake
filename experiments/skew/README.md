# Data skew in pair generation (#52)

**Question.** Pair generation joins every stock with every other stock of its sector. The work of a sector grows with the
square of its size. Does that skew the Spark tasks, and do size-aware partitions or salting help?

**Answer.**

* **Yes, it is skewed.** With the data partitioned by sector, the slowest join task takes **8.4×** the median task.
* **Both fixes remove most of the skew:** size-aware partitions bring it to **2.0×**, salting to **1.6×**.
* **Less skew did not mean a faster job.** By median, size-aware takes 13.8 s against 14.8 s for partitioning by sector,
  which is within the noise (one size-aware run took 29.6 s). Salting is about **twice as slow** (32.0 s), because it
  copies rows: it reads 382 MB of shuffle data instead of 51 MB.
* **Today's project code shows little skew** (1.3×), but for another reason: its slowest stage is not partitioned by
  sector. It takes 155.8 s and does more work than the others, so its time is not comparable with theirs.

## Results

83,818 pairs, 95,751,317 joined rows, medians of 3 timed runs (min–max), 8 cores.

| Strategy | Total runtime (s) | Join tasks | Median task (s) | Slowest task (s) | Slowest / median | Shuffle read (MB) |
|---|---:|---:|---:|---:|---:|---:|
| `project` (code as it is)¹ | 155.8 (152.3–161.9) | 29 | 28.6 | 37.2 | 1.3 (1.3–1.5) | 1,794.6 |
| `by_sector` | 14.8 (13.5–16.8) | 16 | 1.7 | 13.9 | **8.4** (7.7–8.5) | 50.8 |
| `size_aware` | 13.8 (13.4–29.6) | 16 | 5.1 | 10.4 | 2.0 (1.9–2.2) | 67.1 |
| `salted` | 32.0 (26.7–32.1) | 16 | 11.5 | 17.1 | 1.6 (1.4–1.6) | 381.7 |

¹ Also writes the funnel's extra columns and checks, and runs with adaptive execution on; task times are those of its slowest stage,
which is not the same join. Every run: [results/results.csv](results/results.csv); tasks: [results/tasks.csv](results/tasks.csv).

![Histogram of join task times per strategy](results/chart.svg)

The task times are pooled over the timed runs. The chart has no `project` panel (different stage). One slow size-aware run stretches that panel's
right tail.

## What it means for the project

* **Do not partition pair generation by sector alone.** 11 sectors cannot fill 16 tasks evenly: Industrials (241 stocks) has
  28,920 pairs, Communication Services (33 stocks) 528, and whichever core gets Industrials decides when the stage ends.
* **Size-aware partitions are the cheaper fix** if the pipeline is ever repartitioned by sector. Salting costs more than it saves here.
* This experiment changes no pipeline code. The large runtime of `screen_pairs()` is not caused by task skew; what causes it was not investigated here.

## Method

* **Input.** `yf_clean_survivors`, 2020–2024: 1,395,557 returns, 1,159 tickers with a sector, held in memory, so reading small files is not measured.
* **`project`** is `screen_pairs()` from `spark_jobs/pair_candidates.py`, unchanged. The other three join returns inside a sector and
  compute the correlation per pair: `by_sector` repartitions by sector into 16 partitions; `size_aware` gives each sector buckets in
  proportion to its number of pairs (bucket = hash of the day); `salted` gives sectors above the median pair count 16 salts (left side by ticker hash, right side
  copied to every salt).
* **Correctness.** All four give the same pairs, the same number of observations and the same correlations (sum compared to 3 decimals), checked before timing.
* **Adaptive execution is off** for the three variants, so Spark does not split skewed partitions by itself, and on for `project`.
* **Timing.** Wall time of writing all pairs to Spark's `noop` sink; one warm-up, then 3 timed runs in rotating order, with garbage collection
  between runs. Task times come from the Spark UI's REST API (the numbers its stage page shows), which replaces the UI screenshot the issue asks for.

## Limits

* **Milestone universe (1,200 tickers, 2020–2024), not the full universe** the issue asks for (#37). Larger sectors would skew more.
* One laptop, 8 cores, one process: there is no network, so shuffle is cheaper than on a cluster.
* Three timed runs. The ordering of `size_aware` and `by_sector` is not settled by them; the skew ratios and the cost of salting are stable.
* An earlier six-month smoke run (76,822 pairs) gave the same picture: `by_sector` 1.5 s, `size_aware` 2.5 s, `salted` 3.2 s, `project` 10.7 s (one timed run).

## Run

```bash
make bench-skew                                                        # about 20 minutes
make bench-skew ARGS="--start 2021-07-01 --end 2021-12-31 --runs 1"
python experiments/skew/chart.py                                       # results/chart.svg
```

Needs the staged variant and `config/universe_milestone.csv` (#117) for the sectors. The results here were produced by running `bench.py` in a separate container; the `make` target itself was not run.
