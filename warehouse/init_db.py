"""#32: create the DuckDB warehouse and load the dimensions.

    python warehouse/init_db.py                        # /opt/warehouse/pairlake.duckdb, dev universe
    python warehouse/init_db.py --tickers-file config/universe_full.csv
    python warehouse/init_db.py --ddl-only             # tables only, no lake / meta access

Safe to re-run (daily DAG or after a config change):
  * ddl.sql        CREATE ... IF NOT EXISTS
  * dim_date       upsert by date_key from processed/calendar/ (#31); falls back to the NYSE calendar from
                   pandas_market_calendars when the lake has none yet (fresh stack), so the DoD holds on a fresh volume
  * dim_sector     sectors of config/sic_to_sector.csv; new ones appended, keys never change
  * dim_variant    meta.data_variants (#67), merged by variant_id; falls back to config/variants.yml if meta is empty
  * dim_security   one version per (security, ticker): universe tickers + latest raw/securities snapshot (manual wins
                   over sec; config seed if the lake has none) + ticker changes (FB -> META) and successor symbols
                   (FRC -> FRCB); merged by (security_id, valid_from), keys never change. Attribute history
                   (name / sector changes between snapshots) is #34.

Exit codes: 0 ok, 1 error (run logged as failed).
"""
import argparse
import datetime as dt
import sys
import traceback

import pandas as pd

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1]))  # noqa: E402 (no PYTHONPATH)
from warehouse.common import LAKE, ROOT, apply_ddl, connect, db_path, lake_files, latest_snapshot

DEV_UNIVERSE = ROOT / "config" / "universe_dev.csv"
SECTORS_CSV = ROOT / "config" / "sic_to_sector.csv"
MANUAL_CSV = ROOT / "config" / "securities_manual.csv"
CHANGES_CSV = ROOT / "config" / "ticker_changes.csv"
CAL_FALLBACK = (dt.date(2015, 1, 1), dt.date(2027, 12, 31))  # same default range as trading_calendar.py build
MIN_DATE, MAX_DATE = dt.date(1900, 1, 1), dt.date(9999, 12, 31)


# ---------------------------------------------------------------- dim_date

def calendar_days(con):
    """(trade_date, is_trading_day) per calendar day: the lake's processed/calendar/, else computed."""
    pattern = f"{LAKE}/processed/calendar/*.parquet"
    if lake_files(con, pattern):
        return con.execute(f"SELECT trade_date, is_trading_day FROM read_parquet('{pattern}')").df(), "lake"
    import pandas_market_calendars as mcal
    start, end = CAL_FALLBACK
    trading = set(mcal.get_calendar("NYSE").valid_days(start, end).date)
    days = pd.date_range(start, end, freq="D").date
    return pd.DataFrame({"trade_date": days, "is_trading_day": [d in trading for d in days]}), "pandas_market_calendars"


def load_dim_date(con):
    cal, origin = calendar_days(con)
    con.register("cal", cal)
    con.execute("""
        INSERT OR REPLACE INTO dim_date
        WITH c AS (SELECT CAST(trade_date AS DATE) AS d, is_trading_day FROM cal),
             month_end AS (SELECT max(d) AS d FROM c WHERE is_trading_day GROUP BY year(d), month(d))
        SELECT CAST(strftime(c.d, '%Y%m%d') AS INTEGER), c.d, year(c.d), quarter(c.d), month(c.d), day(c.d),
               isodow(c.d), c.is_trading_day, month_end.d IS NOT NULL
        FROM c LEFT JOIN month_end USING (d)""")
    con.unregister("cal")
    return len(cal), origin


# ---------------------------------------------------------------- dim_sector

def sector_ranges():
    return pd.read_csv(SECTORS_CSV)


def load_dim_sector(con, ranges):
    con.register("s", pd.DataFrame({"sector_name": sorted(ranges.sector.dropna().unique())}))
    con.execute("""
        INSERT INTO dim_sector
        SELECT (SELECT coalesce(max(sector_key), 0) FROM dim_sector) + row_number() OVER (ORDER BY sector_name),
               sector_name
        FROM s WHERE sector_name NOT IN (SELECT sector_name FROM dim_sector)""")
    con.unregister("s")
    return con.execute("SELECT count(*) FROM dim_sector").fetchall()[0][0]


# ---------------------------------------------------------------- dim_variant

VARIANT_COLS = ["variant_id", "source", "cleaning_profile", "split_adjust", "gap_policy", "ticker_mapping",
                "dq_exclusions", "universe_mode", "description", "config_hash"]


def variants():
    from dq import meta_log
    with meta_log.connect().cursor() as cur:
        cur.execute(f"SELECT {', '.join(VARIANT_COLS)} FROM meta.data_variants ORDER BY variant_id")
        rows = cur.fetchall()
    if rows:
        return pd.DataFrame(rows, columns=VARIANT_COLS), "meta.data_variants"
    from dq.variants import load
    print("  WARNING meta.data_variants is empty (run `python -m dq.variants`); using config/variants.yml")
    return pd.DataFrame([{"variant_id": k, **v} for k, v in load().items()])[VARIANT_COLS], "config/variants.yml"


def load_dim_variant(con):
    df, origin = variants()
    con.register("v", df)
    upd = ", ".join(f"{c} = v.{c}" for c in VARIANT_COLS[1:])
    con.execute(f"UPDATE dim_variant SET {upd} FROM v WHERE dim_variant.variant_id = v.variant_id")
    con.execute(f"""
        INSERT INTO dim_variant (variant_key, {', '.join(VARIANT_COLS)})
        SELECT (SELECT coalesce(max(variant_key), 0) FROM dim_variant) + row_number() OVER (ORDER BY variant_id),
               {', '.join(VARIANT_COLS)}
        FROM v WHERE variant_id NOT IN (SELECT variant_id FROM dim_variant)""")
    con.unregister("v")
    return len(df), origin


# ---------------------------------------------------------------- dim_security

def _manual_securities(con):
    df = latest_snapshot(con, "securities")
    if df is not None:
        return df, "raw/securities"
    df = pd.read_csv(MANUAL_CSV, dtype={"cik": "Int64", "sic": "Int32"})
    df["delist_date"] = pd.to_datetime(df["delist_date"]).dt.date
    df["source"] = "manual"
    return df, "config seed"


def _ticker_changes(con):
    df = latest_snapshot(con, "ticker_changes")
    if df is None:
        df = pd.read_csv(CHANGES_CSV, dtype={"cik": "Int64"})
    df["change_date"] = pd.to_datetime(df["change_date"]).dt.date
    return df


def _sector(sic, ranges):
    if pd.isna(sic):
        return None
    hit = ranges[(ranges.sic_from <= int(sic)) & (ranges.sic_to >= int(sic))]
    return hit.sector.iloc[0] if len(hit) else None


def _val(*values):
    """First value that is not null."""
    return next((v for v in values if v is not None and not pd.isna(v)), None)


def build_securities(universe, securities, changes, ranges):
    """One row per (security, ticker version): the contract's dim_security columns minus keys + sector name.

    universe   : DataFrame ticker, cik, name, sic, sector (config/universe_*.csv); defines which securities exist
    securities : latest raw/securities rows (source manual / sec); manual wins, matched on ticker or successor
    changes    : old_ticker, new_ticker, change_date
    """
    sec = securities.assign(_prio=securities.source.map({"manual": 0}).fillna(1)).sort_values("_prio")
    by_ticker = {t: r for t, r in sec.drop_duplicates("ticker").set_index("ticker").iterrows()}
    by_successor = {r.successor_ticker: r for _, r in sec[sec.successor_ticker.notna()].drop_duplicates(
        "successor_ticker").iterrows()}
    renamed_from = {r.new_ticker: r for _, r in changes.iterrows()}

    out = []
    for _, u in universe.iterrows():
        succ = by_successor.get(u.ticker)
        s = succ if succ is not None else by_ticker.get(u.ticker)
        first = succ.ticker if succ is not None else u.ticker  # FRCB -> security FRC
        cik = _val(s.cik if s is not None else None, u.get("cik"))
        sic = _val(s.sic if s is not None else None, u.get("sic"))
        delisted_on = s.delist_date if s is not None and bool(_val(s.is_delisted, False)) else None
        # versions: (ticker, valid_from)
        versions = [(first, MIN_DATE)]
        if succ is not None and succ.delist_date is not None and not pd.isna(succ.delist_date):
            versions.append((u.ticker, succ.delist_date + dt.timedelta(days=1)))
        ch = renamed_from.get(u.ticker)
        if ch is not None:
            versions = [(ch.old_ticker, MIN_DATE), (u.ticker, ch.change_date)]
            cik = _val(cik, ch.cik)
        security_id = f"CIK{int(cik)}" if cik is not None else f"T{versions[0][0]}"
        for i, (ticker, valid_from) in enumerate(versions):
            last = i == len(versions) - 1
            out.append({
                "security_id": security_id, "ticker": ticker, "cik": None if cik is None else int(cik),
                "name": _val(s["name"] if s is not None else None, u.get("name"), ticker),
                "sector_name": _val(_sector(sic, ranges), u.get("sector")),
                "valid_from": valid_from,
                "valid_to": MAX_DATE if last else versions[i + 1][1] - dt.timedelta(days=1),
                "is_current": last, "delisted_on": delisted_on,
                "universe_ticker": u.ticker,
            })
    df = pd.DataFrame(out)
    dup = df[df.duplicated(["security_id", "valid_from"], keep=False)]
    if len(dup):
        raise ValueError(f"two universe tickers resolve to one security version:\n{dup}")
    return df


def load_dim_security(con, tickers_file, ranges):
    universe = pd.read_csv(tickers_file, dtype={"cik": "Int64", "sic": "Int32"})
    securities, origin = _manual_securities(con)
    df = build_securities(universe, securities, _ticker_changes(con), ranges)
    con.register("n", df.drop(columns="universe_ticker"))
    con.execute("""
        CREATE OR REPLACE TEMP TABLE n_keyed AS
        SELECT n.* EXCLUDE (sector_name), s.sector_key FROM n LEFT JOIN dim_sector s ON s.sector_name = n.sector_name""")
    cols = ["ticker", "cik", "name", "sector_key", "valid_to", "is_current", "delisted_on"]
    con.execute(f"""
        UPDATE dim_security SET {', '.join(f'{c} = n.{c}' for c in cols)} FROM n_keyed n
        WHERE dim_security.security_id = n.security_id AND dim_security.valid_from = n.valid_from""")
    con.execute(f"""
        INSERT INTO dim_security (security_key, security_id, valid_from, {', '.join(cols)})
        SELECT (SELECT coalesce(max(security_key), 0) FROM dim_security)
                   + row_number() OVER (ORDER BY security_id, valid_from),
               security_id, valid_from, {', '.join(cols)}
        FROM n_keyed n
        WHERE NOT EXISTS (SELECT 1 FROM dim_security d
                          WHERE d.security_id = n.security_id AND d.valid_from = n.valid_from)""")
    con.unregister("n")
    no_sector = df[df.sector_name.isna()].ticker.tolist()
    if no_sector:
        print(f"  WARNING no sector for {no_sector}")
    return len(df), df.security_id.nunique(), origin


# ---------------------------------------------------------------- main

def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    p.add_argument("--ddl-only", action="store_true", help="create tables only")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    args = p.parse_args(argv)

    path = args.db or db_path()
    if args.ddl_only:
        con = connect(path, s3=False)
        apply_ddl(con)
        print(f"tables in {path}: {[r[0] for r in con.execute('SHOW TABLES').fetchall()]}")
        return 0

    from dq import meta_log
    run_id = meta_log.log_run_start("init_db", run_id=args.run_id)
    print(f"[init_db] run_id={run_id} db={path}", flush=True)
    try:
        con = connect(path)
        con.execute("BEGIN")
        apply_ddl(con)
        ranges = sector_ranges()
        n_date, date_from = load_dim_date(con)
        n_sector = load_dim_sector(con, ranges)
        n_var, var_from = load_dim_variant(con)
        n_sec, n_ids, sec_from = load_dim_security(con, args.tickers_file, ranges)
        con.execute("COMMIT")
        print(f"  dim_date     {n_date:>6} days      ({date_from})")
        print(f"  dim_sector   {n_sector:>6} sectors")
        print(f"  dim_variant  {n_var:>6} variants  ({var_from})")
        print(f"  dim_security {n_sec:>6} versions  of {n_ids} securities ({sec_from})")
        for t, n in con.execute("""SELECT table_name, estimated_size FROM duckdb_tables() WHERE NOT temporary ORDER BY 1""").fetchall():
            print(f"    {t:<22} {n:>8} rows")
        meta_log.log_run_end(run_id, rows_in=None, rows_out=n_date + n_sector + n_var + n_sec, rows_quarantined=0)
        return 0
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
