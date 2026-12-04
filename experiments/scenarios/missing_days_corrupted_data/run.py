"""Run issue 74 against isolated copies of the existing lake and metadata."""

import argparse
import datetime as dt
import os
import subprocess
import sys
import tempfile
import uuid
from html import escape
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import yaml

from dq import impact, inject, meta_log, variants
from dq.raw_checks import quality_stage, schema_stage
from dq.runner import DQBlocked
from ingestion.common import read_tickers, s3
from experiments.scenarios.missing_days_corrupted_data.probe import create_metadata_database
from spark_jobs.pair_variants import validate_windows

ROOT = Path(__file__).resolve().parents[3]
DEFAULT_PARAM = impact.DEFAULT_PARAM


def _copy_tree(fs, source, destination):
    files = fs.find(source)
    if not files:
        raise FileNotFoundError(f"Missing lake input: {source}")
    for path in files:
        fs.copy(path, destination + path[len(source):])


def prepare_inputs(fs, root, ticker, dropped_days, spike_day, local_dir):
    """Copy the existing source and inject into every matching raw ingestion."""
    for prefix in ("raw/securities", "raw/corporate_actions", "raw/ticker_changes", "processed/calendar"):
        for branch in ("baseline", "fault", "analytics"):
            _copy_tree(fs, f"lake/{prefix}", f"{root}/{branch}/{prefix}")

    source = "lake/raw/prices/source=yfinance"
    files = sorted(fs.glob(f"{source}/dt=*/*.parquet"))
    if not files:
        raise FileNotFoundError(f"No source Parquet files under {source}")
    counts = {("dropped_day", day): 0 for day in dropped_days}
    counts[("price_x100", spike_day)] = 0
    for path in files:
        suffix = path[len(source):]
        fs.copy(path, f"{root}/baseline/{source[5:]}{suffix}")
        table = pq.read_table(path, filesystem=fs)
        frame = table.to_pandas()
        changed = False
        for (scenario, day) in counts:
            mask = ((frame.ticker.astype(str).str.upper() == ticker)
                    & (pd.to_datetime(frame.trade_date).dt.date == day))
            if mask.any():
                frame, n = inject.apply_scenario(frame, scenario, ticker, day)
                counts[(scenario, day)] += n
                changed = True
        target = f"{root}/fault/{source[5:]}{suffix}"
        if changed:
            import pyarrow as pa
            with fs.open(target, "wb") as file:
                pq.write_table(pa.Table.from_pandas(frame, schema=table.schema, preserve_index=False), file)
        else:
            fs.copy(path, target)
    if any(n == 0 for n in counts.values()):
        raise ValueError(f"Fault dates missing from source data: {counts}")

    local_corrupt = local_dir / "corrupt.parquet"
    inject.corrupt_parquet(local_corrupt)
    corrupt = f"{root}/fault/raw/prices/source=yfinance/dt={spike_day}/issue74-corrupt.parquet"
    fs.put(str(local_corrupt), corrupt)
    return corrupt, counts


def validate_and_recover_corrupt(fs, root, corrupt):
    """Run the raw schema task; retain its quarantine copy and remove only the isolated corrupt input."""
    run_id = meta_log.log_run_start("validate_schema")
    quarantine = lambda check: f"s3://{root}/fault/quarantine/raw/prices/schema_matches/"
    try:
        schema_stage([corrupt], fs, run_id, "raw.prices.yfinance", quarantine)
    except DQBlocked as exc:
        if exc.check.name != "schema_matches":
            meta_log.log_run_end(run_id, status="failed", error=str(exc))
            raise
        meta_log.log_run_end(run_id, status="blocked", error=str(exc))
        copied = quarantine(exc.check).removeprefix("s3://") + corrupt.rsplit("/", 1)[1]
        if not fs.exists(copied):
            raise RuntimeError(f"Quarantine copy missing: {copied}")
        fs.rm(corrupt)
        return run_id
    except Exception as exc:
        meta_log.log_run_end(run_id, status="failed", error=repr(exc))
        raise
    meta_log.log_run_end(run_id, status="failed", error="Corrupted input passed schema validation")
    raise RuntimeError("The corrupted input unexpectedly passed schema validation")


def validate_raw(fs, root, branch):
    """Run the same raw validation stages as the daily DAG for each copied ingestion."""
    prefix = f"{root}/{branch}/raw/prices/source=yfinance"
    files = sorted(fs.glob(f"{prefix}/dt=*/*.parquet"))
    if not files:
        raise FileNotFoundError(f"No copied raw files under {prefix}")
    days = sorted({path.split("/dt=", 1)[1].split("/", 1)[0] for path in files})
    universe = read_tickers(ROOT / "config" / "universe_dev.csv")
    for day in days:
        selected = [path for path in files if f"/dt={day}/" in path]
        quarantine = lambda check: (f"s3://{root}/{branch}/quarantine/raw/prices/"
                                    f"source=yfinance/dt={day}/{check.name}/")
        for stage in ("schema", "quality"):
            run_id = meta_log.log_run_start(f"{branch}_raw_{stage}", logical_date=day)
            try:
                if stage == "schema":
                    rows, quarantined = schema_stage(selected, fs, run_id, "raw.prices.yfinance", quarantine)
                    rows_in = rows
                else:
                    rows, quarantined = quality_stage(
                        selected, fs, run_id, "raw.prices.yfinance", quarantine, universe)
                    rows_in = rows + quarantined
                meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=rows, rows_quarantined=quarantined)
            except DQBlocked as exc:
                meta_log.log_run_end(run_id, status="blocked", error=str(exc))
                raise
            except Exception as exc:
                meta_log.log_run_end(run_id, status="failed", error=repr(exc))
                raise


def run_module(module, args, env):
    command = [sys.executable, "-m", module, *args]
    print("running", " ".join(command), flush=True)
    subprocess.run(command, cwd=ROOT, env=env, check=True)


def run_unchecked_corrupt(env, variant, start, end):
    """Verify that Spark fails on the corrupt file even without DQ checks."""
    run_id = f"issue74.unchecked_corrupt.{end}.1"
    try:
        run_module("spark_jobs.clean_prices", [
            "--variant", variant, "--start", start, "--end", end,
            "--run-id", run_id, "--disable-dq",
        ], env)
    except subprocess.CalledProcessError:
        with meta_log.connect().cursor() as cur:
            cur.execute("SELECT status, error FROM meta.pipeline_runs WHERE run_id = %s", (run_id,))
            result = cur.fetchone()
        if not result or result[0] != "failed" or "issue74-corrupt.parquet" not in (result[1] or ""):
            raise RuntimeError(f"Unchecked run failed for a reason other than the corrupt file: {result}")
        return run_id
    raise RuntimeError("Unchecked staging unexpectedly accepted the corrupted file")


def make_registry(path, tag):
    base = variants.get_variant("yf_clean_survivors")
    profile = {k: base[k] for k in ("split_adjust", "gap_policy", "ticker_mapping", "dq_exclusions")}
    unchecked = {**profile, "gap_policy": "none", "dq_exclusions": False}
    ids = {name: f"{tag}_{name}" for name in ("clean", "unchecked", "checked")}
    config = {
        "profiles": {"scenario_checked": profile, "scenario_unchecked": unchecked},
        "variants": {
            vid: {"source": "yfinance", "cleaning_profile": (
                "scenario_unchecked" if name == "unchecked" else "scenario_checked"),
                  "universe_mode": "survivors", "description": f"Issue 74 {name}"}
            for name, vid in ids.items()
        },
    }
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    variants.upsert(variants.load(path))
    return ids


def save_comparison(fs, root, ids):
    files = fs.glob(f"{root}/analytics/comparison/*.parquet")
    if not files:
        raise FileNotFoundError("Comparison output was not written")
    frames = [pq.read_table(path, filesystem=fs).to_pandas() for path in files]
    comparison = pd.concat(frames, ignore_index=True)
    default = comparison[comparison.param_set_id == DEFAULT_PARAM].copy()
    fields = ["verdict", "sharpe", "total_return", "n_trades"]
    columns = pd.MultiIndex.from_product([fields, list(ids.values())])
    wide = default.pivot(index="pair_id", columns="variant_id", values=fields).reindex(columns=columns)
    names = {vid: name for name, vid in ids.items()}
    wide.columns = [f"{names[vid]}_{field}" for field, vid in wide.columns]
    wide = wide.reset_index()
    for name in ("unchecked", "checked"):
        wide[f"{name}_vs_clean_flip"] = wide[f"{name}_verdict"] != wide["clean_verdict"]
    wide["checked_vs_unchecked_flip"] = wide["checked_verdict"] != wide["unchecked_verdict"]
    summaries = []
    for name, vid in ids.items():
        rows = default[default.variant_id == vid]
        present = rows[rows.present_in_variant]
        summaries.append({"variant": name, "pairs_found": len(present),
                          "accepted": int((present.verdict == "traded").sum()),
                          "rejected": int((present.verdict != "traded").sum())})
    for filename, frame in (("pair_comparison.csv", wide), ("pair_counts.csv", pd.DataFrame(summaries))):
        with fs.open(f"{root}/analytics/{filename}", "w") as file:
            frame.to_csv(file, index=False)
    maximum = max((row["pairs_found"] for row in summaries), default=0) or 1
    labels = []
    for index, row in enumerate(summaries):
        y = 55 + index * 40
        width = 300 * row["accepted"] / maximum
        labels.append(
            f'<text x="15" y="{y + 15}">{escape(row["variant"])}</text>'
            f'<rect x="150" y="{y}" width="{width:.2f}" height="20" fill="#3478a1"/>'
            f'<text x="465" y="{y + 15}">{row["accepted"]} accepted / {row["pairs_found"]} found</text>'
        )
    visual = ('<svg xmlns="http://www.w3.org/2000/svg" width="720" height="200">'
              '<rect width="100%" height="100%" fill="white"/>'
              '<g font-family="sans-serif" font-size="14" fill="#263238">'
              '<text x="15" y="25">Observed pair verdicts (default parameters)</text>'
              + "".join(labels) + '</g></svg>')
    with fs.open(f"{root}/analytics/comparison.svg", "w") as file:
        file.write(visual)
    return len(wide)


def save_impacts(db, ids):
    import duckdb

    run_id = meta_log.log_run_start("scenario_impact")
    con = None
    try:
        con = duckdb.connect(str(db), read_only=True)
        issues = impact.fetch_issues(meta_log)
        total = 0
        for baseline in (ids["unchecked"], ids["clean"]):
            rows = impact.compute(con, issues, ids["checked"], baseline,
                                  checks=("price_jump", "missing_days"))
            total += impact.write(meta_log, rows, ids["checked"], baseline, run_id)
        meta_log.log_run_end(run_id, rows_in=len(issues), rows_out=total, rows_quarantined=0)
        return total
    except Exception as exc:
        meta_log.log_run_end(run_id, status="failed", error=repr(exc))
        raise
    finally:
        if con is not None:
            con.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("formation-start", "formation-end", "test-start", "test-end", "spike-date"):
        parser.add_argument(f"--{option}", type=dt.date.fromisoformat, required=True)
    parser.add_argument("--drop-date", type=dt.date.fromisoformat, action="append", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args(argv)
    fs_, fe, ts, te = map(str, (args.formation_start, args.formation_end, args.test_start, args.test_end))
    validate_windows(fs_, fe, ts, te)
    if not all(args.formation_start <= day <= args.test_end for day in [*args.drop_date, args.spike_date]):
        parser.error("fault dates must be inside the formation/test span")
    if len(set(args.drop_date)) != len(args.drop_date) or args.spike_date in args.drop_date:
        parser.error("fault dates must be distinct")
    ticker = args.ticker.strip().upper()
    if not ticker:
        parser.error("--ticker must not be empty")

    tag = "issue74_" + uuid.uuid4().hex[:12]
    root = f"lake/tmp/{tag}"
    local = Path(tempfile.mkdtemp(prefix=tag + "_"))
    fs = s3()
    create_metadata_database(tag)
    config = local / "variants.yml"
    ids = make_registry(config, tag)
    print(f"metadata_database={tag} lake_root=s3://{root} local_output={local}", flush=True)
    corrupt, counts = prepare_inputs(fs, root, ticker, args.drop_date, args.spike_date, local)
    print(f"faults={counts}", flush=True)
    base_env = os.environ.copy()
    base_env["PAIRLAKE_VARIANTS_CONFIG"] = str(config)
    base_env["PYTHONPATH"] = str(ROOT) + os.pathsep + base_env.get("PYTHONPATH", "")
    base_env.setdefault("SPARK_MASTER", "local[2]")
    first = str(args.formation_start - dt.timedelta(days=45))
    unchecked_env = {**base_env, "PAIRLAKE_LAKE_ROOT": f"s3a://{root}/fault"}
    unchecked_run = run_unchecked_corrupt(unchecked_env, ids["unchecked"], first, te)
    print(f"unchecked corrupt input failed in staging: {unchecked_run}", flush=True)
    blocked_run = validate_and_recover_corrupt(fs, root, corrupt)
    print(f"corrupt file blocked and copied to quarantine: {blocked_run}; resuming after removal", flush=True)
    validate_raw(fs, root, "baseline")
    validate_raw(fs, root, "fault")

    for name, vid in ids.items():
        branch = "baseline" if name == "clean" else "fault"
        env = {**base_env, "PAIRLAKE_LAKE_ROOT": f"s3a://{root}/{branch}"}
        common = ["--variant", vid, "--start", first, "--end", te]
        disabled = ["--disable-dq"] if name == "unchecked" else []
        run_module("spark_jobs.clean_prices", common + disabled, env)
        run_module("spark_jobs.adjust_prices", common + disabled, env)
        if not disabled:
            run_module("spark_jobs.trading_calendar", ["check", *common], env)
        src = f"{root}/{branch}/processed/prices/variant_id={vid}"
        _copy_tree(fs, src, f"{root}/analytics/prices/variant_id={vid}")

    lake = f"s3a://{root}/analytics"
    env = {**base_env, "PAIRLAKE_LAKE_ROOT": lake, "WAREHOUSE_DB": str(local / "scenario.duckdb")}
    run_module("spark_jobs.pair_variants", [
        "--variants-config", str(config), "--formation-start", fs_, "--formation-end", fe,
        "--test-start", ts, "--test-end", te, "--sector-csv", str(ROOT / "config" / "universe_dev.csv"),
        "--prices-root", f"{lake}/prices", "--curated-root", f"{lake}/curated",
        "--comparison-output", f"{lake}/comparison", "--flips-output", f"{lake}/flips",
    ], env)
    pairs = save_comparison(fs, root, ids)
    run_module("warehouse.init_db", [], env)
    for vid in ids.values():
        run_module("warehouse.load_curated", ["--variant", vid], env)
    n = save_impacts(local / "scenario.duckdb", ids)
    print(f"pairs={pairs} persisted_impact_rows={n} lake=s3://{root}/analytics", flush=True)


if __name__ == "__main__":
    main()
