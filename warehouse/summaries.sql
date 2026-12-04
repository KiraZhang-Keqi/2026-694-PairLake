-- #46: dashboard summary tables, rebuilt from scratch by warehouse/refresh_summaries.py (last DAG task).
-- Every dashboard query reads these (plus live meta.* on the issue inspector), never the facts directly.
--
-- Inputs: the star schema (ddl.sql) and a snapshot of the PostgreSQL meta schema copied into DuckDB by the refresh
-- job: meta_pipeline_runs, meta_dq_check_results (detail as JSON text), meta_dq_issue_impact, meta_data_variants,
-- plus summary_scenarios (config/scenarios.yml).
-- Default parameter set for "the" Sharpe of a pair: lb60_in2.0_out0.5 (docs/contracts/curated.md).

-- pair x variant x formation window: verdict + metrics (before/after page #70, audit trail #47)
CREATE OR REPLACE TABLE summary_variant_compare AS
WITH bt AS (
    SELECT b.variant_key, b.pair_id, d.date AS test_start, b.test_end, b.n_trades, b.days_in_market,
           b.total_return, b.sharpe, b.max_drawdown, b.worst_day
    FROM fact_backtest_result b JOIN dim_date d ON d.date_key = b.test_start_key
    WHERE b.param_set_id = 'lb60_in2.0_out0.5')
SELECT v.variant_id, f.pair_id,
       split_part(f.pair_id, ':', 1) AS ticker_a, split_part(f.pair_id, ':', 2) AS ticker_b,
       s.sector_name AS sector, f.formation_start, d.date AS formation_end, f.n_obs,
       f.stage_reached,
       CASE f.stage_reached WHEN 'same_sector' THEN 1 WHEN 'correlated' THEN 2
                            WHEN 'cointegrated' THEN 3 WHEN 'traded' THEN 4 END AS stage_rank,
       f.reject_reason, f.reject_detail, f.corr, f.coint_pvalue, f.corr_threshold, f.coint_threshold,
       ps.hedge_ratio, ps.half_life,
       bt.test_start, bt.test_end, bt.n_trades, bt.days_in_market, bt.total_return, bt.sharpe, bt.max_drawdown,
       bt.worst_day, f.run_id
FROM fact_pair_funnel f
JOIN dim_variant v USING (variant_key)
JOIN dim_date d ON d.date_key = f.formation_end_key
LEFT JOIN dim_sector s USING (sector_key)
LEFT JOIN fact_pair_stats ps USING (variant_key, pair_id, formation_end_key)
LEFT JOIN bt ON bt.variant_key = f.variant_key AND bt.pair_id = f.pair_id AND bt.test_start > d.date
QUALIFY row_number() OVER (PARTITION BY v.variant_id, f.pair_id, d.date ORDER BY bt.test_start) = 1;

-- issue -> pairs -> verdict change (#69 rows joined with the issue itself)
CREATE OR REPLACE TABLE summary_issue_impact AS
SELECT i.impact_id, i.issue_id, c.check_name, c.severity, c.action, c.dataset_id, c.variant_id AS issue_variant_id,
       c.date_from, c.date_to, c.detail, c.quarantine_path, c.run_id AS issue_run_id,
       i.variant_id, i.baseline_variant_id, i.pair_id, i.ticker, i.overlap_days, i.stage_affected,
       i.stage_before, i.stage_after, i.sharpe_before, i.sharpe_after, i.verdict_changed, i.formation_end
FROM meta_dq_issue_impact i
JOIN meta_dq_check_results c ON c.result_id = i.issue_id;

-- one row per DQ problem with its pair impact (issue inspector #48 when meta is not reachable). A problem is
-- (variant, dataset, check, ticker, date range); reruns log it again (the daily DAG re-checks a trailing window), so
-- only its latest failing row is kept: the same rule and the same issue_id as dq/impact.py (#69).
-- meta.dq_check_results keeps every row (run history).
-- A blocked check (nothing was written) that passed on a later attempt of the same task and logical date
-- (run_id <dag>.<task>.<ds>.<try>, same up to <try>) is resolved and left out: that attempt wrote the same window.
-- Other failures stay: a later pass of another window says nothing about this one.
CREATE OR REPLACE TABLE summary_issue_list AS
SELECT c.result_id AS issue_id, c.run_id, c.variant_id, c.dataset_id,
       CASE split_part(c.dataset_id, '.', 1) WHEN 'wh' THEN 'warehouse' ELSE split_part(c.dataset_id, '.', 1) END AS layer,
       c.check_name, c.severity, c.action, c.rows_checked, c.rows_failed, c.ticker, c.date_from, c.date_to, c.detail,
       c.quarantine_path, c.checked_at, r.task_id,
       coalesce(im.affected_pairs, 0) AS affected_pairs, coalesce(im.verdict_changes, 0) AS verdict_changes
FROM meta_dq_check_results c
LEFT JOIN meta_pipeline_runs r USING (run_id)
LEFT JOIN (SELECT issue_id, count(DISTINCT pair_id) AS affected_pairs,
                  count(DISTINCT pair_id) FILTER (WHERE verdict_changed) AS verdict_changes
           FROM meta_dq_issue_impact GROUP BY issue_id) im ON im.issue_id = c.result_id
WHERE NOT c.passed
  AND NOT (c.action = 'block' AND EXISTS (
        SELECT 1 FROM meta_dq_check_results p
        WHERE p.passed AND p.result_id > c.result_id AND p.check_name = c.check_name
          AND p.dataset_id = c.dataset_id AND p.variant_id IS NOT DISTINCT FROM c.variant_id
          AND regexp_replace(p.run_id, '\.[0-9]+$', '') = regexp_replace(c.run_id, '\.[0-9]+$', '')))
QUALIFY row_number() OVER (PARTITION BY c.variant_id, c.dataset_id, c.check_name, c.ticker, c.date_from, c.date_to
                           ORDER BY c.result_id DESC) = 1;

-- pair timeline: DQ issues on either ticker, screening decision and backtest per variant (audit trail #47)
CREATE OR REPLACE TABLE summary_pair_audit AS
WITH pairs AS (SELECT DISTINCT pair_id, ticker_a, ticker_b FROM summary_variant_compare)
SELECT p.pair_id, c.date_from AS event_date, 'dq_issue' AS event_type, c.variant_id, c.ticker,
       c.check_name || ' on ' || c.ticker AS label, c.check_name, c.severity, c.action, c.result_id AS issue_id,
       c.detail
FROM pairs p JOIN meta_dq_check_results c ON NOT c.passed AND c.ticker IN (p.ticker_a, p.ticker_b)
UNION ALL
SELECT pair_id, formation_end, 'screening', variant_id, NULL,
       stage_reached || coalesce(' (' || reject_detail || ')', ''), NULL, NULL, NULL, NULL, NULL
FROM summary_variant_compare
UNION ALL
SELECT pair_id, test_end, 'backtest', variant_id, NULL,
       'Sharpe ' || coalesce(printf('%.2f', sharpe), 'n/a') || ', ' || n_trades || ' trades, worst day '
           || printf('%.1f%%', 100 * worst_day), NULL, NULL, NULL, NULL, NULL
FROM summary_variant_compare WHERE test_end IS NOT NULL;

-- DQ pass rate per layer per day; a check passes in a run when none of its rows failed (issue inspector #48)
CREATE OR REPLACE TABLE summary_dq_daily AS
WITH per_check AS (
    SELECT CAST(min(checked_at) AS DATE) AS day,
           CASE split_part(dataset_id, '.', 1) WHEN 'wh' THEN 'warehouse' ELSE split_part(dataset_id, '.', 1) END AS layer,
           run_id, dataset_id, check_name, bool_and(passed) AS passed,
           count(*) FILTER (WHERE NOT passed) AS issues,
           count(*) FILTER (WHERE NOT passed AND severity = 'critical') AS critical,
           count(*) FILTER (WHERE NOT passed AND severity = 'major') AS major,
           count(*) FILTER (WHERE NOT passed AND severity = 'minor') AS minor
    FROM meta_dq_check_results GROUP BY run_id, dataset_id, check_name, layer)
SELECT day, layer, count(*) AS checks, count(*) FILTER (WHERE passed) AS checks_passed,
       count(*) FILTER (WHERE passed) / count(*) AS pass_rate,
       sum(issues) AS issues, sum(critical) AS critical, sum(major) AS major, sum(minor) AS minor
FROM per_check GROUP BY day, layer ORDER BY day, layer;

-- spread z-score of the default parameter set per pair x variant (supporting chart on the audit trail #47)
CREATE OR REPLACE TABLE summary_pair_zscore AS
SELECT v.variant_id, s.pair_id, d.date AS trade_date, s.price_a, s.price_b, s.spread, s.zscore, s.signal, s.position
FROM fact_signal s JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
WHERE s.param_set_id = 'lb60_in2.0_out0.5';
