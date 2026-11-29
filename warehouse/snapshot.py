"""Share the lake and the warehouse as one file, so a teammate does not re-download SEC, yfinance and Tiingo data.

    python warehouse/snapshot.py export --out /opt/airflow/data/snapshots/pairlake.tar      # default --since 2022-01-01
    python warehouse/snapshot.py restore /opt/airflow/data/snapshots/pairlake.tar          # into this machine's MinIO + DuckDB
    python warehouse/snapshot.py restore <file> --force                                    # replace existing data

Export (read-only on the source):
  lake       every object of s3://lake/raw/ (dt there = ingestion date, all kept), and of processed/ and
             quarantine/staging/ only partitions dt >= --since (dt there = trade date); tmp/ is skipped
  warehouse  a compacted, consistent copy of the DuckDB file (COPY FROM DATABASE), so open readers do not matter
  manifest   manifest.json: date, --since, objects, bytes, fact_daily_price rows per variant

Restore refuses to mix data: if MinIO already has raw/ or processed/ objects, or the DuckDB file exists, it stops
unless --force. With --force it deletes s3://lake/raw/, processed/ and quarantine/ first and keeps the old DuckDB
file as pairlake.duckdb.bak-<timestamp>. Postgres meta (run history) is not part of the snapshot: the first DAG
run registers the variants again.
"""
import argparse
import datetime as dt
import io
import json
import os
import re
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # noqa: E402 (no PYTHONPATH)
from ingestion.common import BUCKET, s3
from warehouse.common import db_path

DATED = ("processed/", "quarantine/staging/")  # dt= is the trade date here
KEEP = ("raw/", "processed/", "quarantine/")
DT = re.compile(r"/dt=(\d{4}-\d{2}-\d{2})/")


def keep(key, since):
    """True if the object belongs in a snapshot that starts at `since` (ISO date string)."""
    if not key.startswith(KEEP):
        return False
    m = DT.search(key)
    return not (m and key.startswith(DATED) and m[1] < since)


def lake_keys(fs):
    return sorted(k.removeprefix(f"{BUCKET}/") for k in fs.find(BUCKET))


def compact_copy(src, dst):
    con = duckdb.connect()
    con.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
    con.execute(f"ATTACH '{dst}' AS dst")
    con.execute("COPY FROM DATABASE src TO dst")
    rows = con.execute("""SELECT v.variant_id, count(*) FROM src.fact_daily_price f
                          JOIN src.dim_variant v USING (variant_key) GROUP BY 1 ORDER BY 1""").fetchall()
    con.close()
    return dict(rows)


def add_bytes(tar, name, data):
    info = tarfile.TarInfo(name)
    info.size, info.mtime = len(data), int(dt.datetime.now().timestamp())
    tar.addfile(info, io.BytesIO(data))


def export(args):
    fs, out = s3(), Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    keys = [k for k in lake_keys(fs) if keep(k, args.since)]
    with tempfile.TemporaryDirectory() as tmp, tarfile.open(out, "w") as tar:
        db = Path(tmp) / "pairlake.duckdb"
        rows = compact_copy(args.db or db_path(), db)
        tar.add(db, arcname="warehouse/pairlake.duckdb")
        total = 0
        for i, key in enumerate(keys, 1):
            data = fs.cat_file(f"{BUCKET}/{key}")
            add_bytes(tar, f"lake/{key}", data)
            total += len(data)
            if i % 2000 == 0:
                print(f"  {i:,}/{len(keys):,} objects", flush=True)
        manifest = {"created": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "since": args.since,
                    "objects": len(keys), "lake_bytes": total, "duckdb_bytes": db.stat().st_size,
                    "fact_daily_price_rows": rows}
        add_bytes(tar, "manifest.json", json.dumps(manifest, indent=2).encode())
    print(json.dumps(manifest, indent=2))
    print(f"wrote {out} ({out.stat().st_size / 2**20:,.0f} MiB)")


def restore(args):
    fs, db = s3(), Path(args.db or db_path())
    if not fs.exists(BUCKET):
        fs.mkdir(BUCKET)
    existing = [k for k in lake_keys(fs) if k.startswith(KEEP)]
    if (existing or db.exists()) and not args.force:
        raise SystemExit(f"refusing to mix data: {len(existing):,} lake objects, DuckDB file exists={db.exists()}. "
                         "Rerun with --force to replace them (old DuckDB kept as .bak).")
    for prefix in KEEP:
        if fs.exists(f"{BUCKET}/{prefix}"):
            fs.rm(f"{BUCKET}/{prefix}", recursive=True)
    if db.exists():
        db.rename(db.with_name(f"{db.name}.bak-{dt.datetime.now():%Y%m%d%H%M%S}"))
    n = 0
    with tarfile.open(args.file) as tar:
        for m in tar:
            if not m.isfile():
                continue
            f = tar.extractfile(m)
            if m.name == "manifest.json":
                print(f.read().decode())
            elif m.name == "warehouse/pairlake.duckdb":
                with open(db, "wb") as w:
                    shutil.copyfileobj(f, w)
            elif m.name.startswith("lake/"):
                fs.pipe_file(f"{BUCKET}/{m.name.removeprefix('lake/')}", f.read())
                n += 1
                if n % 2000 == 0:
                    print(f"  {n:,} objects", flush=True)
    print(f"restored {n:,} lake objects and {db}")


def selftest():
    since = "2022-01-01"
    cases = {"raw/prices/source=yfinance/dt=2020-10-20/part-0.parquet": True,
             "processed/prices/variant_id=yf_clean_pit/dt=2021-12-31/part-0.parquet": False,
             "processed/prices/variant_id=yf_clean_pit/dt=2022-01-03/part-0.parquet": True,
             "processed/calendar/part-0.parquet": True,
             "quarantine/staging/prices/variant_id=x/check=y/dt=2021-06-01/p.parquet": False,
             "quarantine/raw/prices/source=yfinance/dt=2020-10-20/p.parquet": True,
             "tmp/bench/x.parquet": False}
    bad = {k: v for k, v in cases.items() if keep(k, since) != v}
    if bad:
        raise SystemExit(f"selftest FAILED: {bad}")
    print("snapshot selftest OK")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--out", required=True)
    e.add_argument("--since", default="2022-01-01", help="first trade date kept in processed/ and quarantine/staging/")
    e.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    r = sub.add_parser("restore")
    r.add_argument("file")
    r.add_argument("--force", action="store_true", help="replace the lake and the DuckDB file on this machine")
    r.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    sub.add_parser("selftest")
    args = p.parse_args(argv)
    return {"export": export, "restore": restore, "selftest": lambda a: selftest()}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
