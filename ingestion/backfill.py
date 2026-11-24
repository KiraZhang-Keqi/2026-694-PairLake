"""#27 (#37, #63): historical price backfill in yearly chunks -> s3://lake/raw/prices/source=yfinance/dt=<dt>/

    python -m ingestion.backfill --tickers-file config/universe_milestone.csv --start 2020-01-01 --end 2024-12-31
    python -m ingestion.backfill ... --dt 2026-11-24              # resume a backfill started on that day
    python -m ingestion.backfill ... --dt 2026-11-24 --report-only

Per calendar year: one ingestion.prices run over the whole universe, then the tickers without rows are retried once
(in batches). Finished years are recorded in meta.pipeline_runs and skipped on the next start with the same --dt and
universe, so a killed or rate-limited backfill is resumed by running the same command. Keep the same --dt: another dt
is another raw ingestion. File names carry the universe name, so dev / milestone / full runs do not overwrite
each other.

The report counts the Parquet files themselves (rows, distinct ticker + date) and classifies every ticker:
  ok | no_data (not one row) | hole (a year missing between two years with rows) | error (download still failing)
Years missing at the start or end are not failures (listed later / delisted). failed = no_data + hole + error.

Exit codes: 0 ok, 1 error or unresolved downloads (run the same command again), 2 blocked (a year returned
no rows although nothing was rate limited).
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from dq import meta_log
from ingestion.common import BUCKET, ROOT, base_parser, ingestion_date, log, read_tickers, s3
from ingestion.prices import ingest

SOURCE = "yfinance"
DATASET_ID = f"raw.prices.{SOURCE}"
DAG_ID = "backfill"
NO_ROWS = "no rows in window"
REPORT_DIR = ROOT / "data" / "ingestion" / "backfill"


def universe_name(path):
    return re.sub(r"[^a-z0-9]+", "_", Path(path).stem.lower().removeprefix("universe_")).strip("_")


def year_chunks(start, end):
    """Calendar years clipped to [start, end]."""
    return [(max(start, dt.date(y, 1, 1)), min(end, dt.date(y, 12, 31))) for y in range(start.year, end.year + 1)]


def label(chunk):
    return f"{chunk[0]:%Y%m%d}_{chunk[1]:%Y%m%d}"


def main_run_id(name, chunk, day):
    return f"{DAG_ID}.prices_{SOURCE}__{name}_{label(chunk)}.{day}.1"


def retry_prefix(name, chunk, day):
    return f"{DAG_ID}.prices_{SOURCE}__{name}_{label(chunk)}_retry.{day}."


def _query(sql, *params):
    with meta_log.connect().cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def run_row(run_id):
    """(status, started_at) of a run, or (None, None)."""
    rows = _query("SELECT status, started_at FROM meta.pipeline_runs WHERE run_id = %s", run_id)
    return rows[0] if rows else (None, None)


def reasons(run_id):
    """{ticker: reason} a prices run logged with its last failed_tickers_pct check."""
    rows = _query("""SELECT detail -> 'reasons' FROM meta.dq_check_results
                     WHERE run_id = %s AND check_name = 'failed_tickers_pct' ORDER BY result_id DESC LIMIT 1""", run_id)
    return rows[0][0] if rows else {}


def retries(name, chunk, day):
    """Retry runs of a chunk, oldest first: [(run_id, status, started_at)]."""
    return _query("""SELECT run_id, status, started_at FROM meta.pipeline_runs
                     WHERE starts_with(run_id, %s) ORDER BY started_at""", retry_prefix(name, chunk, day))


def pending(name, chunk, day):
    """What still has to happen for a chunk: ('main', {}), ('retry', {ticker: reason}) or (None, {})."""
    status, started = run_row(main_run_id(name, chunk, day))
    if status != "success":
        return "main", {}
    done = [r for r in retries(name, chunk, day) if r[1] == "success" and r[2] >= started]
    open_ = reasons(done[-1][0]) if done else reasons(main_run_id(name, chunk, day))
    if done:  # "no rows" was confirmed by the retry; only real errors are still open
        open_ = {t: r for t, r in open_.items() if r != NO_ROWS}
    return ("retry", open_) if open_ else (None, {})


def run_chunk(name, chunk, day, tickers, args):
    """Returns 'ok', 'blocked' or 'errors' (download errors left after the retry)."""
    what, todo = pending(name, chunk, day)
    if args.force:
        what = "main"
    if what is None:
        log.info("chunk %s: already done, skipped", label(chunk))
        return "ok"
    if what == "main":
        res = ingest(tickers, *chunk, source=SOURCE, day=day, run_id=main_run_id(name, chunk, day), tag=name,
                     batch_size=args.batch_size, sleep=args.sleep, solo_retry=False, base_delay=args.backoff)
        if res["status"] == "blocked":
            return "blocked"
        what, todo = pending(name, chunk, day)
    if what == "retry":
        n = len(retries(name, chunk, day)) + 1  # new number = new files; never replaces an earlier retry's rows
        log.info("chunk %s: retry %d for %d tickers", label(chunk), n, len(todo))
        ingest(sorted(todo), *chunk, source=SOURCE, day=day, run_id=f"{retry_prefix(name, chunk, day)}{n}",
               tag=f"{name}-retry{n}", batch_size=args.batch_size, sleep=args.sleep, solo_retry=False,
               allow_empty=True, base_delay=args.backoff)
        what, todo = pending(name, chunk, day)
    return "errors" if what else "ok"


def classify(tickers, chunk_tickers, errors):
    """{ticker: ok | no_data | hole | error}; chunk_tickers = list of ticker sets, one per year, in time order."""
    out = {}
    for t in tickers:
        have = [i for i, s in enumerate(chunk_tickers) if t in s]
        if t in errors:
            out[t] = "error"
        elif not have:
            out[t] = "no_data"
        else:
            out[t] = "hole" if len(have) != have[-1] - have[0] + 1 else "ok"
    return out


def index_exits(tickers_file):
    """{ticker: index_exit} of the former index members in a universe file."""
    df = pd.read_csv(tickers_file)
    if "index_exit" not in df.columns:
        return {}
    df = df.dropna(subset=["index_exit"])
    return {t: dt.date.fromisoformat(str(d)[:10]) for t, d in zip(df.ticker, df.index_exit)}


def build_report(name, day, tickers, chunks, exits):
    fs = s3()
    base = f"{BUCKET}/raw/prices/source={SOURCE}/dt={day}"
    rep = {"universe": name, "dt": str(day), "tickers": len(tickers), "chunks": []}
    chunk_tickers, errors, first_seen = [], set(), {}
    for c in chunks:
        # main files: part-<name>-<window>-NNN, retry files: part-<name>-retry<n>-<window>-NNN
        files = sorted(fs.glob(f"{base}/part-{name}-{label(c)}-*.parquet")
                       + fs.glob(f"{base}/part-{name}-retry*-{label(c)}-*.parquet"))
        rows, size, firsts, keys = 0, 0, {}, []
        for f in files:
            size += fs.size(f)
            df = pq.read_table(f, columns=["ticker", "trade_date"], filesystem=fs).to_pandas()
            rows += len(df)
            keys.append(df)
        if keys:
            df = pd.concat(keys, ignore_index=True).drop_duplicates()
            firsts, distinct = df.groupby("ticker").trade_date.min().to_dict(), len(df)
        else:
            distinct = 0
        chunk_tickers.append(set(firsts))
        for t, d in firsts.items():
            first_seen[t] = min(d, first_seen.get(t, d))
        what, todo = pending(name, c, day)
        errors |= set(todo)
        secs = _query("""SELECT coalesce(sum(extract(epoch FROM ended_at - started_at)), 0) FROM meta.pipeline_runs
                         WHERE run_id = %s OR starts_with(run_id, %s)""",
                      main_run_id(name, c, day), retry_prefix(name, c, day))[0][0]
        rep["chunks"].append({"window": label(c), "complete": what is None, "files": len(files), "rows": rows,
                              "distinct_rows": distinct, "tickers": len(firsts), "bytes": size,
                              "seconds": round(float(secs), 1)})
    status = classify(tickers, chunk_tickers, errors)
    for kind in ("no_data", "hole", "error"):
        rep[kind] = sorted(t for t, s in status.items() if s == kind)
    rep["failed"] = sum(len(rep[k]) for k in ("no_data", "hole", "error"))
    rep["failed_pct"] = rep["failed"] / max(len(tickers), 1)
    # a former member whose first row is after its index exit: probably the symbol now belongs to someone else
    rep["suspect_reused"] = sorted(t for t, d in exits.items() if t in first_seen and first_seen[t] > d)
    for k in ("rows", "distinct_rows", "bytes", "seconds"):
        rep[k] = sum(c[k] for c in rep["chunks"])
    return rep


def markdown(rep, min_rows):
    """Section for docs/dataset_sizes.md."""
    lines = [f"### `{rep['universe']}` backfill, dt={rep['dt']}", "",
             "| Window | Complete | Files | Rows | Tickers with rows | MB | Runtime |", "|---|---|---|---|---|---|---|"]
    for c in rep["chunks"]:
        lines.append(f"| {c['window']} | {'yes' if c['complete'] else '**no**'} | {c['files']} | "
                     f"{c['distinct_rows']:,} | {c['tickers']:,} | {c['bytes'] / 1e6:.1f} | {c['seconds']:.0f} s |")
    lines += [f"| **total** | | | **{rep['distinct_rows']:,}** | {rep['tickers']:,} requested | "
              f"{rep['bytes'] / 1e6:.1f} | {rep['seconds'] / 60:.1f} min |", "",
              f"* Distinct (ticker, trade_date) rows: **{rep['distinct_rows']:,}** "
              f"({'≥' if rep['distinct_rows'] >= min_rows else '**below**'} {min_rows:,}); "
              f"duplicates across files: {rep['rows'] - rep['distinct_rows']:,}",
              f"* Failed tickers: **{rep['failed']}/{rep['tickers']} ({rep['failed_pct']:.2%})** = "
              f"no data {len(rep['no_data'])}, hole {len(rep['hole'])}, download error {len(rep['error'])}"]
    for k in ("no_data", "hole", "error", "suspect_reused"):
        if rep[k]:
            more = f" … (+{len(rep[k]) - 40})" if len(rep[k]) > 40 else ""
            lines.append(f"* {k}: {', '.join(rep[k][:40])}{more}")
    return "\n".join(lines)


def main(argv=None):
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--tickers-file", required=True)
    p.add_argument("--start", required=True, type=dt.date.fromisoformat)
    p.add_argument("--end", required=True, type=dt.date.fromisoformat, help="inclusive")
    p.add_argument("--batch-size", type=int, default=50)
    p.add_argument("--sleep", type=float, default=2.0, help="seconds between batches")
    p.add_argument("--backoff", type=float, default=15.0, help="first retry delay of a failed batch (doubles)")
    p.add_argument("--force", action="store_true", help="download finished years again")
    p.add_argument("--report-only", action="store_true")
    p.add_argument("--min-rows", type=int, default=1_000_000, help="row_count_gt threshold (logged as warn)")
    args = p.parse_args(argv)
    if args.start > args.end:
        p.error("--start is after --end")

    day, name = ingestion_date(args), universe_name(args.tickers_file)
    tickers = read_tickers(args.tickers_file)
    chunks = year_chunks(args.start, args.end)
    run_id = meta_log.log_run_start(f"backfill_{name}", logical_date=day, dag_id=DAG_ID, run_id=args.run_id)
    log.info("run_id=%s universe=%s (%d tickers) years=%d; resume with --dt %s", run_id, name, len(tickers),
             len(chunks), day)
    try:
        code, note = 0, None
        if not args.report_only:
            for c in chunks:
                result = run_chunk(name, c, day, tickers, args)
                if result == "blocked":
                    code, note = 2, f"chunk {label(c)} returned no rows"
                    if any("rate limit" in r.lower() for r in reasons(main_run_id(name, c, day)).values()):
                        code, note = 1, f"rate limited in chunk {label(c)}; wait, then resume with --dt {day}"
                    break
                if result == "errors":
                    code, note = 1, f"unresolved download errors in chunk {label(c)}; resume with --dt {day}"
                    if any("rate limit" in r.lower() for r in pending(name, c, day)[1].values()):
                        note = f"rate limited in chunk {label(c)}; wait, then resume with --dt {day}"
                        break  # more requests only make it worse
        rep = build_report(name, day, tickers, chunks, index_exits(args.tickers_file))
        if args.report_only and any(not c["complete"] for c in rep["chunks"]):
            code, note = 1, f"incomplete chunks; resume with --dt {day}"
        meta_log.log_check(run_id, DATASET_ID, "backfill_failed_tickers_pct", "minor", "warn",
                           rep["failed_pct"] < 0.02, rows_checked=len(tickers), rows_failed=rep["failed"],
                           detail={k: rep[k] for k in ("no_data", "hole", "error", "suspect_reused")})
        meta_log.log_check(run_id, DATASET_ID, "row_count_gt", "major", "warn",
                           rep["distinct_rows"] >= args.min_rows, rows_checked=rep["distinct_rows"], rows_failed=0,
                           detail={"min_rows": args.min_rows})
        REPORT_DIR.mkdir(parents=True, exist_ok=True)
        path = REPORT_DIR / f"{name}_{day}.json"
        path.write_text(json.dumps(rep, indent=1, default=str))
        print("\n" + markdown(rep, args.min_rows) + f"\n\nreport: {path}", flush=True)
        if note:
            log.error("%s", note)
        meta_log.log_run_end(run_id, rows_in=len(tickers), rows_out=rep["distinct_rows"], rows_quarantined=0,
                             status={0: "success", 1: "failed", 2: "blocked"}[code], error=note)
        return code
    except BaseException as e:  # also Ctrl-C: the run must not stay 'running'
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


if __name__ == "__main__":
    sys.exit(main())
