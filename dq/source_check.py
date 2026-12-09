"""#73: cross-source reconciliation check `source_disagreement` (yfinance vs. Tiingo).

    python -m dq.source_check                                   # tiingo_clean_survivors vs. yf_clean_survivors
    python -m dq.source_check --variant tiingo_clean_pit --reference yf_clean_pit
    python -m dq.source_check --dry-run                         # print the issues, write nothing

Compares the staged prices of two variants that differ only in their source, as loaded into `fact_daily_price`
(same cleaning profile, so both are split-adjusted the same way and any difference comes from the source). Only
tickers both sources deliver are compared; a ticker one source lacks entirely is a coverage gap, reported as such
(detail.coverage) and not logged as an issue per day.

A ticker-day fails when
  * `close_diff`     both sources have a real (not gap-filled) close and |close / reference close - 1| > --tolerance
                     (default 0.5 %): a wrong or shifted print, or a different adjustment convention;
  * `filled_vs_real` one source has a real close and the other only a gap-filled one, and they differ by more than
                     the tolerance: the fill hides a real move (or a bad print);
  * `missing_in_reference` / `missing_in_variant`
                     the day exists in one source only (inside the dates the other source covers that ticker or not:
                     e.g. Tiingo serving a halted stock at a frozen price for months).

Logged like every row-level check (dq/README.md): one `meta.dq_check_results` row per ticker and run of consecutive
failing trading days with the same reason, variant_id = the checked variant (the "before" of scenario `source`),
dataset `wh.fact_daily_price`, severity major, action warn (the two sources are kept as separate variants; nothing is
dropped). detail = reason, reference variant, tolerance, largest relative difference, example days. One passed row
when nothing fails. `python -m dq.impact --scenario source` then links each issue to the pairs it touches (#69).
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # noqa: E402

CHECK, DATASET, SEVERITY, ACTION = "source_disagreement", "wh.fact_daily_price", "major", "warn"


def load(con, variant_id):
    return con.execute("""
        SELECT p.source_ticker AS ticker, d.date AS trade_date, p.close, p.volume, p.is_filled
        FROM fact_daily_price p JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
        WHERE v.variant_id = ?""", [variant_id]).df().assign(trade_date=lambda d: pd.to_datetime(d.trade_date).dt.date)


def compare(variant, reference, tolerance=0.005):
    """Failing ticker-days: DataFrame(ticker, trade_date, reason, close, close_reference, rel_diff) and coverage.

    variant / reference: DataFrames with ticker, trade_date, close, is_filled (one row per ticker-day)."""
    common = sorted(set(variant.ticker) & set(reference.ticker))
    coverage = {"tickers_variant": int(variant.ticker.nunique()), "tickers_reference": int(reference.ticker.nunique()),
                "tickers_compared": len(common),
                "only_in_variant": sorted(set(variant.ticker) - set(reference.ticker)),
                "only_in_reference": sorted(set(reference.ticker) - set(variant.ticker))}
    for k in ("only_in_variant", "only_in_reference"):   # the yfinance variants hold the 1,200-ticker universe
        coverage[k + "_n"] = len(coverage[k])
    cols = ["ticker", "trade_date", "close", "is_filled"]
    j = variant.loc[variant.ticker.isin(common), cols].merge(
        reference.loc[reference.ticker.isin(common), cols], on=["ticker", "trade_date"], how="outer",
        suffixes=("", "_reference"), indicator=True)
    rel = j.close / j.close_reference - 1
    both = j["_merge"] == "both"
    filled, filled_ref = j.is_filled.fillna(False).astype(bool), j.is_filled_reference.fillna(False).astype(bool)
    off = both & (rel.abs() > tolerance)
    reason = pd.Series(pd.NA, index=j.index, dtype="object")
    reason[off & ~filled & ~filled_ref] = "close_diff"
    reason[off & (filled ^ filled_ref)] = "filled_vs_real"
    reason[j["_merge"] == "left_only"] = "missing_in_reference"
    reason[j["_merge"] == "right_only"] = "missing_in_variant"
    out = j.assign(reason=reason, rel_diff=rel)[reason.notna()]
    out = out[["ticker", "trade_date", "reason", "close", "close_reference", "rel_diff"]]
    coverage["ticker_days_compared"] = int(len(j))
    return out.sort_values(["ticker", "trade_date"]).reset_index(drop=True), coverage


def issues(failed, trading_days, variant_id, reference_id, tolerance):
    """One issue per ticker and run of consecutive trading days with the same reason (log_checks row dicts)."""
    pos = {d: i for i, d in enumerate(sorted(trading_days))}
    rows = []
    for (ticker, reason), g in failed.groupby(["ticker", "reason"], sort=True):
        g = g.sort_values("trade_date")
        idx = g.trade_date.map(pos)
        run = (idx.diff() != 1).cumsum()
        for _, r in g.groupby(run):
            worst = r.rel_diff.abs().max()
            rows.append(dict(
                dataset_id=DATASET, variant_id=variant_id, check_name=CHECK, severity=SEVERITY, action=ACTION,
                passed=False, rows_failed=len(r), ticker=ticker, date_from=r.trade_date.min(),
                date_to=r.trade_date.max(),
                detail={"reason": reason, "reference_variant": reference_id, "tolerance": tolerance,
                        "max_abs_rel_diff": None if pd.isna(worst) else round(float(worst), 6),
                        "examples": [{"date": str(x.trade_date), "close": _num(x.close),
                                      "close_reference": _num(x.close_reference)} for x in r.head(3).itertuples()]}))
    return rows


def _short(names, n=10):
    return f"{len(names)} ({', '.join(names[:n])}{', ...' if len(names) > n else ''})" if names else "0"


def _num(x):
    return None if pd.isna(x) else round(float(x), 4)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--variant", default="tiingo_clean_survivors", help="variant checked (issues are logged for it)")
    p.add_argument("--reference", default="yf_clean_survivors", help="variant it is compared with")
    p.add_argument("--tolerance", type=float, default=0.005)
    p.add_argument("--db", help="DuckDB warehouse file (default: warehouse.common.db_path())")
    p.add_argument("--run-id")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)

    import duckdb
    from warehouse.common import db_path

    con = duckdb.connect(args.db or db_path(), read_only=True)
    var, ref = load(con, args.variant), load(con, args.reference)
    if var.empty or ref.empty:
        raise SystemExit(f"no prices for {args.variant if var.empty else args.reference} in the warehouse")
    failed, coverage = compare(var, ref, args.tolerance)
    days = [r[0] for r in con.execute("SELECT date FROM dim_date WHERE is_trading_day").fetchall()]
    rows = issues(failed, days, args.variant, args.reference, args.tolerance)
    by_reason = failed.reason.value_counts().to_dict()
    print(f"[{CHECK}] {args.variant} vs. {args.reference}: {coverage['tickers_compared']} tickers, "
          f"{coverage['ticker_days_compared']} ticker-days, {len(failed)} failing ({by_reason}) -> {len(rows)} issues; "
          f"only in {args.variant}: {_short(coverage['only_in_variant'])}; "
          f"only in {args.reference}: {_short(coverage['only_in_reference'])}")
    for r in rows:
        print(f"  {r['ticker']:<6} {r['date_from']} -> {r['date_to']} {r['rows_failed']:>4} days  {r['detail']['reason']}"
              f"  max |diff| {r['detail']['max_abs_rel_diff']}")
    if args.dry_run:
        return 0

    from dq import meta_log
    run_id = meta_log.log_run_start("source_disagreement", variant_id=args.variant, run_id=args.run_id)
    base = dict(run_id=run_id, rows_checked=coverage["ticker_days_compared"])
    cov = {"tickers_compared": coverage["tickers_compared"],
           **{f"{k}{s}": (coverage[k][:20] if s == "" else coverage[k + "_n"])
              for k in ("only_in_variant", "only_in_reference") for s in ("", "_n")}}
    detail_ok = {"reference_variant": args.reference, "tolerance": args.tolerance, "coverage": cov}
    if rows:
        for r in rows:
            r.update(base)
            r["detail"]["coverage"] = cov
        meta_log.log_checks(rows)
    else:
        meta_log.log_checks([dict(base, dataset_id=DATASET, variant_id=args.variant, check_name=CHECK,
                                  severity=SEVERITY, action=ACTION, passed=True, rows_failed=0, detail=detail_ok)])
    meta_log.log_run_end(run_id, rows_in=coverage["ticker_days_compared"], rows_out=coverage["ticker_days_compared"],
                         rows_quarantined=0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
