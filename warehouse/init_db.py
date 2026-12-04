"""#32: create the DuckDB warehouse and load the dimensions.

    python warehouse/init_db.py                        # /opt/warehouse/pairlake.duckdb, dev universe
    python warehouse/init_db.py --tickers-file config/universe_full.csv
    python warehouse/init_db.py --ddl-only             # tables only, no lake / meta access
    python warehouse/init_db.py --as-of 2026-11-29     # effective date of attribute changes (default today)

Safe to re-run (daily DAG or after a config change):
  * ddl.sql        CREATE ... IF NOT EXISTS
  * dim_date       upsert by date_key from processed/calendar/ (#31); falls back to the NYSE calendar from
                   pandas_market_calendars when the lake has none yet (fresh stack), so the DoD holds on a fresh volume
  * dim_sector     sectors of config/sic_to_sector.csv; new ones appended, keys never change
  * dim_variant    meta.data_variants (#67), merged by variant_id; falls back to config/variants.yml if meta is empty
  * dim_security   SCD Type 2 (#34). One segment per (security, ticker): universe tickers + latest raw/securities
                   snapshot (manual wins over sec; config seed if the lake has none) + ticker changes (FB -> META)
                   and successor symbols (FRC -> FRCB). merge_dim_security() keeps the history:
                     - a name or sector change on the segment open at --as-of closes its version (valid_to =
                       as-of - 1, is_current = false) and opens a new one from as-of; segments that ended before
                       as-of keep the attributes they were recorded with
                     - cik / delisted_on are corrections: overwritten on every version unless the merge predates
                       an existing later version, in which case the later corrections are retained
                     - splitting a version rekeys existing price and pair facts in the affected date interval
                     - security_id never changes, so price history stitches across a ticker change
                   Keys never change; the same input on the same day changes nothing.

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

def _manual_securities(con, as_of=None):
    df = latest_snapshot(con, "securities", as_of)
    if df is not None:
        return df, "raw/securities"
    if as_of is not None and as_of < dt.date.today():
        raise ValueError(f"historical securities snapshot unavailable on or before {as_of}")
    df = pd.read_csv(MANUAL_CSV, dtype={"cik": "Int64", "sic": "Int32"})
    df["delist_date"] = pd.to_datetime(df["delist_date"]).dt.date
    df["source"] = "manual"
    return df, "config seed"


def _ticker_changes(con, as_of=None):
    df = latest_snapshot(con, "ticker_changes", as_of)
    if df is None:
        if as_of is not None and as_of < dt.date.today():
            raise ValueError(f"historical ticker_changes snapshot unavailable on or before {as_of}")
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


def build_securities(universe, securities, changes, ranges, *, require_snapshot_attributes=False):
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
    incomplete = []
    for _, u in universe.iterrows():
        succ = by_successor.get(u.ticker)
        s = succ if succ is not None else by_ticker.get(u.ticker)
        # a historical load needs the snapshot's name and a SIC that maps to a sector; CIK is optional: FDIC filers
        # (FRCB, SBNY) have none and get security_id T<ticker>, as in a current load
        if require_snapshot_attributes and (
            s is None or pd.isna(s.sic)
            or _sector(s.sic, ranges) is None or pd.isna(s["name"]) or not str(s["name"]).strip()
        ):
            incomplete.append(u.ticker)
            continue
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
    if incomplete:
        raise ValueError("historical security snapshot lacks name or mapped SIC for: "
                         + ", ".join(sorted(incomplete)[:10]))
    df = pd.DataFrame(out)
    dup = df[df.duplicated(["security_id", "valid_from"], keep=False)]
    if len(dup):
        raise ValueError(f"two universe tickers resolve to one security version:\n{dup}")
    return df


TRACKED = ["name", "sector_key"]   # SCD2: a change opens a new version
CORRECTED = ["cik", "delisted_on"]  # SCD1: overwritten on every version of the security


def _day(x):
    """date or None from a date / Timestamp / NaT / None."""
    return None if x is None or pd.isna(x) else pd.Timestamp(x).date()


def _same(a, b):
    a_null, b_null = a is None or pd.isna(a), b is None or pd.isna(b)
    return (a_null and b_null) or (not a_null and not b_null and a == b)


def merge_dim_security(con, segments, as_of):
    """SCD2 merge of `segments` into dim_security; returns (versions opened, versions closed by a change).

    segments: one row per (security_id, ticker) segment, columns security_id, ticker, cik, name, sector_key,
              valid_from, valid_to, is_current, delisted_on (build_securities() with sector_key resolved).
    For each segment, the existing versions with the same security_id and ticker:
      none                      -> insert the segment as one version
      latest one unchanged      -> stretch it to the segment end (a new ticker change can end it); the first version
                                   starts at the segment start (a ticker change can split an existing segment)
      name/sector changed and the segment is open at as_of (and its latest version started before as_of)
                                -> close the latest version at as_of - 1, open a new one [as_of, segment end]
      historical as_of          -> split or correct only the version active on that date, preserving later versions
      changed otherwise         -> overwrite a same-day version; ended segments keep their recorded attributes
    """
    cur = con.execute("SELECT * FROM dim_security").df()
    for c in ("valid_from", "valid_to", "delisted_on"):
        cur[c] = cur[c].map(_day)
    next_key = int(cur.security_key.max()) + 1 if len(cur) else 1
    updates, inserts, remaps, shifted_keys, closed = {}, [], [], [], 0
    future_ids = set(cur.loc[cur.valid_from > as_of, "security_id"]) if len(cur) else set()
    latest = cur.sort_values("valid_from").drop_duplicates("security_id", keep="last").set_index("security_id")

    for seg in segments.to_dict("records"):
        if seg["security_id"] in future_ids:
            seg.update({c: latest.loc[seg["security_id"], c] for c in CORRECTED})
        seg_from, seg_to = _day(seg["valid_from"]), _day(seg["valid_to"])
        mine = cur[(cur.security_id == seg["security_id"]) & (cur.ticker == seg["ticker"])].sort_values("valid_from")
        if mine.empty:
            if seg["security_id"] in future_ids:
                raise ValueError(f"historical ticker {seg['ticker']} conflicts with existing later security history")
            inserts.append({**seg, "valid_from": seg_from, "valid_to": seg_to})
            continue
        first, last = mine.iloc[0].to_dict(), mine.iloc[-1].to_dict()
        if seg["security_id"] in future_ids:
            active = mine[(mine.valid_from <= as_of) & (mine.valid_to >= as_of)]
            if len(active) > 1:
                raise ValueError(f"overlapping security versions for {seg['security_id']} at {as_of}")
            if active.empty and seg_from <= as_of <= seg_to:
                raise ValueError(f"historical ticker {seg['ticker']} has no matching version at {as_of}")
            if len(active) and seg_from <= as_of <= seg_to:
                row = active.iloc[0].to_dict()
                if not all(_same(row[c], seg[c]) for c in TRACKED):
                    if row["valid_from"] == as_of:
                        updates.setdefault(row["security_key"], row).update({c: seg[c] for c in TRACKED})
                    else:
                        prior_end, prior_current = row["valid_to"], bool(row["is_current"])
                        updates.setdefault(row["security_key"], row).update(
                            valid_to=as_of - dt.timedelta(days=1), is_current=False)
                        inserts.append({**seg, "valid_from": as_of,
                                        "valid_to": prior_end, "is_current": prior_current})
                        remaps.append((row["security_key"], len(inserts) - 1, as_of, prior_end))
                        closed += 1
            continue
        if first["valid_from"] != seg_from:  # stored in `updates`; `row` below is this dict when first is last
            if first["valid_from"] < seg_from:
                shifted_keys.append(first["security_key"])
            updates.setdefault(first["security_key"], first)["valid_from"] = seg_from
        changed = not all(_same(last[c], seg[c]) for c in TRACKED)
        open_at = seg_from <= as_of <= seg_to
        row = updates.setdefault(last["security_key"], last)
        if changed and open_at and row["valid_from"] < as_of:
            row.update(valid_to=as_of - dt.timedelta(days=1), is_current=False)
            inserts.append({**seg, "valid_from": as_of, "valid_to": seg_to})
            remaps.append((row["security_key"], len(inserts) - 1, as_of, seg_to))
            closed += 1
        else:
            if changed and row["valid_from"] >= as_of:
                row.update({c: seg[c] for c in TRACKED})
            row.update(valid_to=seg_to, is_current=bool(seg["is_current"]))

    cols = ["security_id", "ticker", "cik", "name", "sector_key", "valid_from", "valid_to", "is_current", "delisted_on"]
    if updates:
        u = pd.DataFrame(list(updates.values()))[["security_key", "valid_from", "valid_to", "is_current"] + TRACKED]
        con.register("u", u)
        con.execute(f"""UPDATE dim_security SET {', '.join(f'{c} = u.{c}' for c in u.columns[1:])}
                        FROM u WHERE dim_security.security_key = u.security_key""")
        con.unregister("u")
    if inserts:
        i = pd.DataFrame(inserts)[cols]
        i.insert(0, "security_key", range(next_key, next_key + len(i)))
        con.register("i", i)
        con.execute(f"INSERT INTO dim_security (security_key, {', '.join(cols)}) SELECT security_key, {', '.join(cols)} FROM i")
        con.unregister("i")
    if remaps:
        mapped = pd.DataFrame([
            (old_key, next_key + index, int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d")))
            for old_key, index, start, end in remaps
        ], columns=["old_key", "new_key", "start_key", "end_key"])
        con.register("security_remaps", mapped)
        for table, date_col, key_cols in (
            ("fact_daily_price", "date_key", ("security_key",)),
            ("fact_pair_funnel", "formation_end_key", ("security_key_a", "security_key_b")),
            ("fact_pair_stats", "formation_end_key", ("security_key_a", "security_key_b")),
        ):
            for key_col in key_cols:
                con.execute(f"""UPDATE {table} SET {key_col} = r.new_key FROM security_remaps r
                                WHERE {table}.{key_col} = r.old_key
                                  AND {table}.{date_col} BETWEEN r.start_key AND r.end_key""")
        con.unregister("security_remaps")
    if shifted_keys:
        con.register("shifted_security_keys", pd.DataFrame({"security_key": shifted_keys}))
        for table, date_col, key_cols in (
            ("fact_daily_price", "date_key", ("security_key",)),
            ("fact_pair_funnel", "formation_end_key", ("security_key_a", "security_key_b")),
            ("fact_pair_stats", "formation_end_key", ("security_key_a", "security_key_b")),
        ):
            for key_col in key_cols:
                con.execute(f"""UPDATE {table} SET {key_col} = replacement.security_key
                    FROM shifted_security_keys shifted
                    JOIN dim_security original ON original.security_key = shifted.security_key
                    JOIN dim_security replacement ON replacement.security_id = original.security_id
                    WHERE {table}.{key_col} = shifted.security_key
                      AND {table}.{date_col} < CAST(strftime(original.valid_from, '%Y%m%d') AS INTEGER)
                      AND {table}.{date_col} BETWEEN CAST(strftime(replacement.valid_from, '%Y%m%d') AS INTEGER)
                                                AND CAST(strftime(replacement.valid_to, '%Y%m%d') AS INTEGER)""")
        con.unregister("shifted_security_keys")
    fix = segments[~segments.security_id.isin(future_ids)].drop_duplicates("security_id")[["security_id"] + CORRECTED]
    con.register("f", fix)
    con.execute(f"""UPDATE dim_security SET {', '.join(f'{c} = f.{c}' for c in CORRECTED)}
                    FROM f WHERE dim_security.security_id = f.security_id""")
    con.unregister("f")
    return len(inserts), closed


def load_dim_security(con, tickers_file, ranges, as_of=None):
    as_of = as_of or dt.date.today()
    universe = pd.read_csv(tickers_file, dtype={"cik": "Int64", "sic": "Int32"})
    securities, origin = _manual_securities(con, as_of)
    df = build_securities(universe, securities, _ticker_changes(con, as_of), ranges,
                          require_snapshot_attributes=as_of < dt.date.today())
    opened, closed = merge_dim_security(con, with_sector_keys(con, df), as_of)
    no_sector = df[df.sector_name.isna()].ticker.tolist()
    if no_sector:
        print(f"  WARNING no sector for {no_sector}")
    return len(df), df.security_id.nunique(), opened, closed, origin


def with_sector_keys(con, df):
    """build_securities() output with sector_name replaced by dim_sector.sector_key."""
    keys = dict(con.execute("SELECT sector_name, sector_key FROM dim_sector").fetchall())
    out = df.drop(columns=["universe_ticker", "sector_name"]).copy()
    out["sector_key"] = df.sector_name.map(keys).astype("Int64")
    return out


# ---------------------------------------------------------------- main

def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    p.add_argument("--ddl-only", action="store_true", help="create tables only")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    p.add_argument("--as-of", type=dt.date.fromisoformat, default=dt.date.today(),
                   help="effective date of name / sector changes in dim_security (default today)")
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
        n_sec, n_ids, opened, closed, sec_from = load_dim_security(con, args.tickers_file, ranges, args.as_of)
        con.execute("COMMIT")
        print(f"  dim_date     {n_date:>6} days      ({date_from})")
        print(f"  dim_sector   {n_sector:>6} sectors")
        print(f"  dim_variant  {n_var:>6} variants  ({var_from})")
        print(f"  dim_security {n_sec:>6} segments  of {n_ids} securities ({sec_from}); "
              f"{opened} versions opened, {closed} closed by a name/sector change as of {args.as_of}")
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
