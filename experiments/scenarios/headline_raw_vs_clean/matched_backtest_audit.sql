-- Read-only comparison of identical pair, parameter, and test window.
-- Expected for the Dec 4 snapshot: matched_rows=450, pos_to_nonpos=0.
WITH raw AS (
  SELECT b.* FROM fact_backtest_result b
  JOIN dim_variant v ON v.variant_key = b.variant_key
  WHERE v.variant_id = 'yf_raw_survivors'
), cleaned AS (
  SELECT b.* FROM fact_backtest_result b
  JOIN dim_variant v ON v.variant_key = b.variant_key
  WHERE v.variant_id = 'yf_clean_pit'
), matched AS (
  SELECT raw.pair_id, raw.param_set_id, raw.test_start_key, raw.test_end,
         raw.total_return AS raw_return, cleaned.total_return AS clean_return,
         raw.sharpe AS raw_sharpe, cleaned.sharpe AS clean_sharpe,
         raw.n_trades AS raw_trades, cleaned.n_trades AS clean_trades
  FROM raw JOIN cleaned
    ON raw.pair_id = cleaned.pair_id
   AND raw.param_set_id = cleaned.param_set_id
   AND raw.test_start_key = cleaned.test_start_key
   AND raw.test_end = cleaned.test_end
)
SELECT count(*) AS matched_rows,
       count(*) FILTER (WHERE raw_return > 0 AND clean_return <= 0) AS pos_to_nonpos
FROM matched;
