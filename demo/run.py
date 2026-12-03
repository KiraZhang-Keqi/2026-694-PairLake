"""Build an isolated synthetic dashboard database without running the Airflow/Spark DAG."""

import copy
import datetime as dt
import json
import os
import sys
import tempfile
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dq import inject
from dq.impact import IMPACT_COLS, compute, group_scenarios, load_scenarios
from dq.variants import load as load_variants
from warehouse import load_curated, mock_data, refresh_summaries
from warehouse.common import apply_ddl, db_path

FAULTS = ROOT / "demo" / "faults.yml"
DB_NAME = "issue60-demo.duckdb"
SEED = 695


def generate_prices(faults):
    rng = np.random.default_rng(SEED)
    days = mock_data.trading_days()
    true = mock_data.true_prices(days, rng)
    state = copy.deepcopy(rng.bit_generator.state)
    pristine = true.stack().rename("pristine_adj_close").reset_index().rename(columns={"level_1": "ticker"})
    long = pristine.rename(columns={"pristine_adj_close": "adj_close"})
    events = []
    for fault in faults:
        if fault["scenario"] != "price_x100":
            raise ValueError(f"unsupported demo fault: {fault['scenario']}")
        day = dt.date.fromisoformat(str(fault["trade_date"]))
        long, changed = inject.apply_scenario(long, fault["scenario"], fault["ticker"], day)
        events.append((fault["ticker"].upper(), day, changed))
    faulty = long.pivot(index="trade_date", columns="ticker", values="adj_close")
    dataset = pristine.merge(long.rename(columns={"adj_close": "injected_adj_close"}),
                             on=["trade_date", "ticker"], validate="one_to_one")
    dataset["source_ticker"] = dataset["ticker"]
    dataset.loc[(dataset.ticker == "META") & (dataset.trade_date < mock_data.META_CHANGE), "source_ticker"] = "FB"
    dataset.loc[(dataset.ticker == "FRCB") & (dataset.trade_date <= mock_data.FRC_DELIST), "source_ticker"] = "FRC"

    variants = load_variants()
    clean_prices, _ = mock_data.variant_prices(true, variants, rng)
    rng.bit_generator.state = state
    faulty_prices, _ = mock_data.variant_prices(faulty, variants, rng)
    prices = {
        vid: faulty_prices[vid] if v["source"] == "yfinance" and not v["dq_exclusions"] else clean_prices[vid]
        for vid, v in variants.items()
    }
    return days, variants, prices, clean_prices, dataset, events


def injection_verdict_impacts(impact, baseline_prices, before):
    """Keep only verdict flips that disappear without the injection."""
    if impact.empty:
        return impact
    tables = mock_data.pair_results(baseline_prices, before, f"synthetic.control.{before}")
    baseline = tables["pair_funnel"][["pair_id", "stage_reached"]]
    backtests = tables["backtest"]
    if not backtests.empty:
        backtests = backtests[backtests.param_set_id == mock_data.DEFAULT_PARAM][["pair_id", "sharpe"]]
        baseline = baseline.merge(backtests, on="pair_id", how="left", validate="one_to_one")
    else:
        baseline = baseline.assign(sharpe=np.nan)
    comparison = impact.merge(baseline, on="pair_id", how="left", validate="many_to_one")
    control_stage = comparison.stage_reached.fillna("not_in_universe")
    control_differs = ((control_stage != comparison.stage_after) |
                       ((comparison.sharpe * comparison.sharpe_after) < 0))
    return comparison.loc[comparison.verdict_changed & ~control_differs, IMPACT_COLS]


def validate_hero(con):
    hero = load_scenarios()["hero"]
    focus = hero["focus_pairs"][0]
    rows = con.execute("""SELECT variant_id, stage_reached, total_return
                          FROM summary_variant_compare WHERE pair_id = ? AND variant_id IN (?, ?)""",
                       [focus, hero["before"], hero["after"]]).fetchall()
    result = {variant: (stage, ret) for variant, stage, ret in rows}
    before = result.get(hero["before"])
    after = result.get(hero["after"])
    if (len(rows) != 2 or not before or not after or before[0] != "traded" or after[0] != "traded"
            or before[1] is None or after[1] is None or before[1] <= 0 or after[1] >= 0):
        raise RuntimeError(f"synthetic hero comparison does not show a profitable-to-losing {focus} pair: {rows}")
    print(f"Synthetic hero {focus}: return {before[1]:.4f} -> {after[1]:.4f}", flush=True)


def build(db, curated, faults):
    days, variants, prices, clean_prices, dataset, events = generate_prices(faults)
    con = duckdb.connect(str(db))
    try:
        apply_ddl(con)
        mock_data.load_dims(con, days, variants)
        con.register("synthetic_prices", dataset)
        con.execute("CREATE TABLE demo_synthetic_prices AS SELECT * FROM synthetic_prices")
        con.unregister("synthetic_prices")
        for vid in sorted(variants):
            run_id = f"synthetic.demo.{vid}"
            tables = mock_data.pair_results(prices[vid], vid, run_id)
            for name, frame in tables.items():
                if frame.empty:
                    continue
                directory = curated / name / f"variant_id={vid}"
                directory.mkdir(parents=True, exist_ok=True)
                frame.drop(columns=["variant_id"]).to_parquet(directory / "part-0.parquet", index=False)
            load_curated.run(con, load_curated._NoMeta(), run_id, vid, load_curated.ORDER, curated)

        refresh_summaries.ensure_meta_tables(con)
        run_id = "synthetic.demo.inject"
        con.execute("""INSERT INTO meta_pipeline_runs
                       (run_id, dag_id, task_id, started_at, ended_at, status)
                       VALUES (?, 'synthetic_demo', 'inject', current_timestamp, current_timestamp, 'success')""",
                    [run_id])
        result_id = 0
        for ticker, day, changed in events:
            for vid, variant in variants.items():
                if variant["source"] != "yfinance" or variant["dq_exclusions"]:
                    continue
                result_id += 1
                con.execute("""INSERT INTO meta_dq_check_results
                    (result_id, run_id, variant_id, dataset_id, check_name, severity, action, passed,
                     rows_checked, rows_failed, ticker, date_from, date_to, detail, checked_at)
                    VALUES (?, ?, ?, 'synthetic.prices', 'synthetic_price_x100', 'major', 'warn', false,
                            NULL, ?, ?, ?, ?, ?, current_timestamp)""",
                    [result_id, run_id, vid, changed, ticker, day, day,
                     json.dumps({"scenario": "price_x100", "origin": "synthetic injection"})])
        issues = con.execute("SELECT * FROM meta_dq_check_results WHERE NOT passed").df()
        impacts = []
        for (before, after), (_, checks) in group_scenarios(load_scenarios()).items():
            impact = compute(con, issues, before, after, checks)
            impacts.append(injection_verdict_impacts(impact, clean_prices[before], before))
        impact = pd.concat(impacts, ignore_index=True)
        if len(impact):
            impact.insert(0, "impact_id", range(1, len(impact) + 1))
            impact["run_id"] = run_id
            con.register("demo_impact", impact[["impact_id"] + IMPACT_COLS + ["run_id"]])
            con.execute("INSERT INTO meta_dq_issue_impact SELECT * FROM demo_impact")
        counts = refresh_summaries.refresh(con, "mock")
        if not counts["summary_variant_compare"]:
            raise RuntimeError("no synthetic comparisons generated")
        validate_hero(con)
        con.execute("CHECKPOINT")
    finally:
        con.close()


def main():
    config = yaml.safe_load(FAULTS.read_text(encoding="utf-8"))
    faults = config["faults"]
    if not isinstance(faults, list) or not faults:
        raise ValueError("demo/faults.yml must contain at least one fault")
    directory = Path(os.environ.get("DEMO_DIR", "/opt/warehouse")).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / DB_NAME
    if target.is_symlink() or target.resolve() == Path(db_path()).resolve():
        raise ValueError("demo database must not be the shared warehouse or a symlink")
    with tempfile.TemporaryDirectory(prefix="issue60-demo-", dir=directory) as tmp:
        tmp = Path(tmp)
        generated = tmp / DB_NAME
        build(generated, tmp / "curated", faults)
        os.replace(generated, target)
    print(f"Synthetic demo database: {target}", flush=True)


if __name__ == "__main__":
    main()
