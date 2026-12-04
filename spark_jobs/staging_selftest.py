"""#29/#30: end-to-end selftest of clean_prices.py + adjust_prices.py on a synthetic lake in a temp folder.

    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m spark_jobs.staging_selftest

Runs the real jobs; the lake is a local folder and dq/meta_log.py is replaced by a recorder, so nothing is written to
MinIO or PostgreSQL. Asserts: hard checks + quarantine (no row vanishes), split adjustment, one issue per big move,
stale partitions removed on a re-run, schema_matches blocks, and day-by-day runs == one run over the window.
"""
import contextlib
import datetime as dt
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from dq import meta_log, runner
from ingestion.prices import SCHEMA
from spark_jobs import adjust_prices, clean_prices

D = dt.date
DAYS = [D(2024, 6, d) for d in (3, 4, 5, 6, 7, 10, 11, 12, 13, 14)]
START, END = DAYS[0], DAYS[-1]
AT = pd.Timestamp("2024-07-01", tz="UTC")
VID = "yf_clean_pit"
RENAME = D(2024, 6, 10)  # OLDX -> NEWX, inside the window (FB -> META is outside it)


class Recorder:
    def __init__(self):
        self.checks, self.runs = [], []

    def start(self, task_id=None, **kw):
        self.runs.append({"task": task_id})
        return f"manual.{task_id}.2024-06-14.{len(self.runs)}"

    def end(self, run_id, rows_in=None, rows_out=None, rows_quarantined=None, status="success", error=None):
        self.runs[-1].update(rows_in=rows_in, rows_out=rows_out, q=rows_quarantined, status=status, error=error)

    def log_checks(self, rows):
        self.checks += [dict(r) for r in rows]
        return list(range(len(self.checks) - len(rows) + 1, len(self.checks) + 1))

    def log_check(self, run_id, dataset_id, check_name, severity, action, passed, **kw):
        return self.log_checks([dict(check_name=check_name, action=action, passed=passed, **kw)])[0]


def raw_rows():
    rows = []

    def add(t, day, price, at=AT, volume=100):
        rows.append(dict(ticker=t, trade_date=day, open=price, high=price, low=price, close=price, adj_close=price,
                         volume=volume, dividends=0.0, stock_splits=0.0, source="yfinance", ingested_at=at))

    for i, day in enumerate(DAYS):
        if day != D(2024, 6, 5):
            add("GAP1", day, 10.0 + i / 10)                  # 1 missing day: filled by ffill_1
        if day not in (D(2024, 6, 6), D(2024, 6, 7)):
            add("GAP2", day, 20.0 + i / 10)                  # 2 missing days: stay missing
        add("SPLT", day, 50.0 + i / 10)                      # 2:1 on 06-07, served split-adjusted
        add("SPIN", day, 60.0 + i / 10)                      # spin-off on 06-07 (yfinance: split 1.25), -20 % unadjusted
        add("JUMP", day, {3: 45.0, 7: 90.0}.get(i, 30.0))    # +50 % on 06-06, +200 % on 06-12 (and back)
        add("REAL", day, 10.0 if i < 4 else 16.0)            # +60 % on 06-07, reviewed as a real move
        add("DEAD", day, 5.0 + i / 10)                       # delisted 06-11
        add("OLDX" if day < RENAME else "NEWX", day, 40.0 + i / 10)  # symbol change OLDX -> NEWX on 06-10
    add("GAP1", DAYS[0], 99.0, at=AT - pd.Timedelta(days=1))  # superseded by the later ingestion
    add("GAP1", DAYS[1], 10.1)                                # exact duplicate
    add("NDAT", None, 1.0)                                    # null trade_date (two rows: none may vanish)
    add("NDAT", None, 2.0)
    add("NING", DAYS[0], 1.0, at=None)                        # null ingested_at ...
    add("NING", DAYS[0], 1.5)                                 # ... must not take the good row with it
    add("NCLO", DAYS[0], None)                                # null price
    add("NEGP", DAYS[0], -1.0)
    return rows


def put(lake, path, df, schema=None):
    f = lake / path / "part-0.parquet"
    f.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False), f)


def build_lake(lake):
    put(lake, "raw/prices/source=yfinance/dt=2024-07-01", pd.DataFrame(raw_rows()), SCHEMA)
    ts = pa.timestamp("us", tz="UTC")
    put(lake, "raw/corporate_actions/source=yfinance/dt=2024-07-01",
        pd.DataFrame([dict(ticker="SPLT", ex_date=D(2024, 6, 7), action_type="split", value=2.0, ingested_at=AT),
                      dict(ticker="SPIN", ex_date=D(2024, 6, 7), action_type="split", value=1.25, ingested_at=AT)]),
        pa.schema([("ticker", pa.string()), ("ex_date", pa.date32()), ("action_type", pa.string()),
                   ("value", pa.float64()), ("ingested_at", ts)]))
    put(lake, "raw/securities/source=manual/dt=2024-07-01",
        pd.DataFrame([dict(ticker="DEAD", successor_ticker=None, is_delisted=True, delist_date=D(2024, 6, 11))]),
        pa.schema([("ticker", pa.string()), ("successor_ticker", pa.string()), ("is_delisted", pa.bool_()),
                   ("delist_date", pa.date32())]))
    put(lake, "raw/ticker_changes/source=manual/dt=2024-07-01",
        pd.DataFrame([dict(old_ticker="FB", new_ticker="META", change_date=D(2022, 6, 9)),
                      dict(old_ticker="OLDX", new_ticker="NEWX", change_date=RENAME)]),
        pa.schema([("old_ticker", pa.string()), ("new_ticker", pa.string()), ("change_date", pa.date32())]))
    (lake / "reviews.csv").write_text("ticker,trade_date,verdict,evidence\nREAL,2024-06-07,real_move,selftest\n"
                                      "JUMP,2024-06-06,unconfirmed,selftest\n")
    put(lake, "processed/calendar",
        pd.DataFrame([dict(trade_date=d, is_trading_day=d in DAYS)
                      for d in (D(2024, 6, 1) + dt.timedelta(n) for n in range(30))]),
        pa.schema([("trade_date", pa.date32()), ("is_trading_day", pa.bool_())]))


@contextlib.contextmanager
def patched(lake, rec):
    saved = [(m, n, getattr(m, n)) for m, n in (
        (adjust_prices, "REVIEWS_CSV"), (clean_prices, "LAKE"), (adjust_prices, "LAKE"), (runner, "LAKE"), (meta_log, "log_run_start"),
        (meta_log, "log_run_end"), (meta_log, "log_checks"), (meta_log, "log_check"))]
    for m in (clean_prices, adjust_prices, runner):
        m.LAKE = f"file://{lake}"
    adjust_prices.REVIEWS_CSV = lake / "reviews.csv"
    meta_log.log_run_start, meta_log.log_run_end = rec.start, rec.end
    meta_log.log_checks, meta_log.log_check = rec.log_checks, rec.log_check
    try:
        yield rec
    finally:
        for m, n, v in saved:
            setattr(m, n, v)


def read(lake, path):
    files = sorted((lake / path).rglob("*.parquet")) if (lake / path).exists() else []
    if not files:
        return pd.DataFrame()
    return pd.concat([pq.ParquetFile(f).read().to_pandas() for f in files], ignore_index=True)


def both(*window, vid=VID):
    a = ["--variant", vid, *window]
    return clean_prices.main(a), adjust_prices.main(a)


def full(lake):
    build_lake(lake)
    window = ("--start", str(START), "--end", str(END))
    with patched(lake, Recorder()) as rec:
        assert both(*window) == (0, 0), rec.runs
    clean, adjust = rec.runs
    raw = raw_rows()

    # every raw row is accounted for: output + quarantine + superseded (1) + exact duplicate (1)
    n_q = sum(len(read(lake, f"quarantine/staging/variant_id={VID}/check={c}"))
              for c in ("not_null_key", "not_null", "positive_price"))
    print("clean", clean, "quarantined files", n_q)
    assert clean["rows_in"] == len(raw) and n_q == clean["q"] == 5
    assert clean["rows_out"] + clean["q"] + 1 + 1 == len(raw)
    q = read(lake, f"quarantine/staging/variant_id={VID}/check=not_null_key")
    assert sorted(q.ticker) == ["NDAT", "NDAT", "NING"] and q.dq_result_id.notna().all(), q

    px = read(lake, f"processed/prices/variant_id={VID}").set_index(["ticker", "trade_date"]).sort_index()
    assert "NING" in px.index.get_level_values(0)
    s = px.loc["SPLT"]
    assert s.loc[D(2024, 6, 6), "close"] == 2 * s.loc[D(2024, 6, 6), "adj_close"] and s.ret_1d.abs().max() < 0.01
    filled = px[px.is_filled]
    assert ("GAP1", D(2024, 6, 5)) in filled.index and not any(t == "GAP2" for t, _ in filled.index)
    assert max(px.loc["DEAD"].index) == D(2024, 6, 11)

    # one issue per flagged row, quarantined rows point to their own issue
    big = read(lake, f"processed/flags/big_moves/variant_id={VID}")
    issues = [c for c in rec.checks if c["check_name"] == "price_jump" and not c["passed"]]
    confirmed = [c for c in issues if c["detail"].get("reason") == "confirmed_move"]
    assert [(c["ticker"], c["date_from"], c["action"]) for c in confirmed] == [("REAL", D(2024, 6, 7), "warn")]
    assert 0.59 < px.loc[("REAL", D(2024, 6, 7)), "ret_1d"] < 0.61
    issues = [c for c in issues if c not in confirmed]
    big = big[big.ticker != "REAL"]
    # a quarantined jump does not reappear on the next real row: that return is null, and nothing else is > 40 %
    assert not (px.drop(index=("REAL", D(2024, 6, 7))).ret_1d.abs() > 0.4).any(), px[px.ret_1d.abs() > 0.4]
    jump_rows = px.loc["JUMP"]
    real_jump_rows = jump_rows[~jump_rows.is_filled]
    firsts = [real_jump_rows.index[real_jump_rows.index > c["date_from"]].min() for c in issues if c["ticker"] == "JUMP"]
    assert all(real_jump_rows.loc[d, "ret_1d"] != real_jump_rows.loc[d, "ret_1d"] for d in firsts if d == d), firsts
    assert sorted((c["ticker"], c["date_from"]) for c in issues) == sorted(zip(big.ticker, big.trade_date)), issues
    assert len(issues) >= 2 and all(c["date_from"] == c["date_to"] for c in issues)
    qj = read(lake, f"quarantine/staging/variant_id={VID}/check=price_jump")
    assert qj.dq_result_id.nunique() == len(qj) == len(issues), qj
    for r in qj.itertuples():
        c = rec.checks[r.dq_result_id - 1]
        assert (c["ticker"], c["date_from"]) == (r.ticker, r.trade_date)

    # ticker change (#75), mapping on: one continuous NEWX history, one ticker_change issue with action fix
    old_days = [d for d in DAYS if d < RENAME]
    tc = [c for c in rec.checks if c["check_name"] == "ticker_change" and not c["passed"]]
    assert [(c["ticker"], c["action"], c["rows_failed"], c["date_from"], c["date_to"]) for c in tc] == \
        [("NEWX", "fix", len(old_days), old_days[0], old_days[-1])], tc
    assert tc[0]["detail"]["old_ticker"] == "OLDX" and tc[0]["detail"]["mapped"] is True
    nx = px.loc["NEWX"]
    assert list(nx.index) == DAYS and "OLDX" not in px.index.get_level_values(0)
    assert set(nx.loc[old_days, "source_ticker"]) == {"OLDX"} and nx.ret_1d.abs().max() < 0.01  # no break at the rename

    # corporate_action: every split / spin-off day of an adjusting profile is recorded as fixed (#25)
    ca = [c for c in rec.checks if c["check_name"] == "corporate_action" and not c["passed"]]
    assert sorted((c["ticker"], c["date_from"], c["action"]) for c in ca) == \
        [("SPIN", D(2024, 6, 7), "fix"), ("SPLT", D(2024, 6, 7), "fix")], ca
    assert px.loc["SPIN"].ret_1d.abs().max() < 0.01
    print("corporate_action OK (adjusted profile: split and spin-off logged as fix)")

    # raw profile: NVDA-style fake drop stays in, logged once as split_not_adjusted
    with patched(lake, Recorder()) as rec:
        assert both(*window, vid="yf_raw_survivors") == (0, 0), rec.runs
    r = read(lake, "processed/prices/variant_id=yf_raw_survivors").set_index(["ticker", "trade_date"])
    assert r.loc[("SPLT", D(2024, 6, 7)), "ret_1d"] < -0.45
    split = [c for c in rec.checks if (c.get("detail") or {}).get("reason") == "split_not_adjusted" and not c["passed"]]
    assert [(c["ticker"], c["date_from"]) for c in split] == [("SPLT", D(2024, 6, 7))]
    # the spin-off moves the unadjusted price < 40 %: no price_jump, so corporate_action is its only issue (warn);
    # the 2:1 split is already a price_jump and is not logged twice
    assert -0.25 < r.loc[("SPIN", D(2024, 6, 7)), "ret_1d"] < -0.15
    ca = [c for c in rec.checks if c["check_name"] == "corporate_action" and not c["passed"]]
    assert [(c["ticker"], c["date_from"], c["action"]) for c in ca] == [("SPIN", D(2024, 6, 7), "warn")], ca

    # ticker change, mapping off: two separate histories, same issue logged with action warn
    tc = [c for c in rec.checks if c["check_name"] == "ticker_change" and not c["passed"]]
    assert [(c["ticker"], c["action"], c["rows_failed"]) for c in tc] == [("NEWX", "warn", len(old_days))], tc
    assert tc[0]["detail"]["mapped"] is False
    assert list(r.loc["OLDX"].index) == old_days and list(r.loc["NEWX"].index) == [d for d in DAYS if d >= RENAME]
    print("ticker change OK (mapped: fix, one history; not mapped: warn, two histories)")

    # re-run with stale partitions: inside the window removed, outside kept
    stale = [f"{p}/variant_id={VID}{c}" for p, c in (("processed/prices", ""), ("processed/prices_clean", ""),
             ("processed/flags/big_moves", ""), ("quarantine/staging", "/check=price_jump"),
             ("quarantine/staging", "/check=not_null"))]
    for p in stale:
        src = next((lake / p).rglob("*.parquet"))
        for day in ("2024-06-08", "2024-05-31"):  # a Saturday inside the window, a day before it
            (lake / p / f"dt={day}").mkdir()
            shutil.copy(src, lake / p / f"dt={day}" / "part-old.parquet")
    with patched(lake, Recorder()) as rec:
        assert both(*window) == (0, 0), rec.runs
    for p in stale:
        assert not (lake / p / "dt=2024-06-08").exists() and (lake / p / "dt=2024-05-31").exists(), p
        shutil.rmtree(lake / p / "dt=2024-05-31")
    print("full window OK")
    return read(lake, f"processed/prices/variant_id={VID}")


def daily(lake, want):
    build_lake(lake)
    for day in DAYS:
        with patched(lake, Recorder()) as rec:
            assert both("--date", str(day)) == (0, 0), rec.runs
    got = read(lake, f"processed/prices/variant_id={VID}")
    key = ["ticker", "trade_date"]
    a, b = (x.drop(columns="run_id").sort_values(key).reset_index(drop=True) for x in (want, got))
    pd.testing.assert_frame_equal(a, b)
    print(f"daily == full window OK ({len(b)} rows, {int(b.is_filled.sum())} filled)")


def schema(lake):
    build_lake(lake)
    p = "raw/prices/source=yfinance/dt=2024-07-01"
    df, i = pd.DataFrame(raw_rows()), SCHEMA.get_field_index("close")
    for name, bad, bad_schema in (
            ("missing column", df.drop(columns="volume"), SCHEMA.remove(SCHEMA.get_field_index("volume"))),
            ("wrong type", df.assign(close=df.close.astype(str)), SCHEMA.set(i, pa.field("close", pa.string())))):
        put(lake, p, bad, bad_schema)
        with patched(lake, Recorder()) as rec:
            rc = clean_prices.main(["--variant", VID, "--start", str(START), "--end", str(END)])
        assert rc == 2 and rec.runs[-1]["status"] == "blocked", (name, rc, rec.runs)
        print(f"schema blocks OK ({name})")


def main():
    root = Path(tempfile.mkdtemp(prefix="staging_selftest_"))
    try:
        want = full(root / "full")
        daily(root / "daily", want)
        schema(root / "schema")
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print("staging selftest OK")


if __name__ == "__main__":
    sys.exit(main())
