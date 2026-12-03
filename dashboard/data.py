"""Data access for the dashboard API: DuckDB summary tables (#46) + the meta schema (live PostgreSQL, #48).

Sources
  * warehouse  $WAREHOUSE_DB or $WAREHOUSE_DIR/pairlake.duckdb, filled by the DAG (refresh_summaries.py)
  * demo       $WAREHOUSE_DIR/demo.duckdb, MOCK pair results from warehouse/mock_data.py (`make demo-data`)
  $DASHBOARD_DATA = auto (default) | warehouse | demo; a request may pass ?source=. auto = warehouse once it has
  summaries, else demo.

Meta queries are written once and run on either engine: live PostgreSQL (`meta.*` tables) or the DuckDB file, where
refresh_summaries.py creates `meta.*` views over its snapshot. Live is used for the warehouse source when PostgreSQL
answers; the demo source reads its own (mock) meta.

DuckDB is opened read-only and closed after every query, so the Airflow writer is never blocked for long. Results
are cached per (file mtime, query) for a few seconds.
"""
import os
import time

import duckdb
import pandas as pd

WAREHOUSE_DIR = os.getenv("WAREHOUSE_DIR", "/opt/warehouse")
WAREHOUSE_DB = os.getenv("WAREHOUSE_DB") or os.path.join(WAREHOUSE_DIR, "pairlake.duckdb")
DEMO_DB = os.getenv("DEMO_DB") or os.path.join(WAREHOUSE_DIR, "demo.duckdb")
STAGES = ["same_sector", "correlated", "cointegrated", "traded"]

_cache = {}


def _cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (time.time(), val)
    if len(_cache) > 500:
        _cache.clear()
    return val


# ---------------------------------------------------------------- sources

def _has_summaries(path):
    if not os.path.exists(path):
        return False
    try:
        con = duckdb.connect(path, read_only=True)
        try:
            return con.execute("SELECT count(*) FROM summary_variant_compare").fetchone()[0] > 0
        finally:
            con.close()
    except Exception:
        return False


def available():
    """{key: path} of the sources that have summary tables, in preference order."""
    def scan():
        out = {}
        if _has_summaries(WAREHOUSE_DB):
            out["warehouse"] = WAREHOUSE_DB
        if _has_summaries(DEMO_DB):
            out["demo"] = DEMO_DB
        return out
    return _cached(("available",), 10, scan)


def status():
    """What the warehouse holds when the dashboard has nothing to show (No-data page): prices per variant,
    pair result rows, summary rows, and whether the demo file exists."""
    out = {"warehouse": {"exists": os.path.exists(WAREHOUSE_DB)}, "demo": os.path.exists(DEMO_DB)}
    if not out["warehouse"]["exists"]:
        return out
    try:
        con = duckdb.connect(WAREHOUSE_DB, read_only=True)
    except Exception as e:  # locked by a writer, or not a DuckDB file
        out["warehouse"]["error"] = str(e)
        return out
    try:
        tables = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
        count = lambda t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] if t in tables else None
        prices = []
        if {"fact_daily_price", "dim_variant"} <= tables:
            prices = [{"variant": v, "rows": n} for v, n in con.execute(
                "SELECT v.variant_id, count(*) FROM fact_daily_price f JOIN dim_variant v USING (variant_key) "
                "GROUP BY 1 ORDER BY 1").fetchall()]
        out["warehouse"].update(prices=prices, pair_rows=count("fact_pair_funnel"),
                                summary_rows=count("summary_variant_compare"))
    finally:
        con.close()
    return out


def resolve(source=None):
    """(key, path) for a requested source; (None, None) when there is no data at all."""
    avail = available()
    if not avail:
        return None, None
    want = source or os.getenv("DASHBOARD_DATA", "auto")
    key = want if want in avail else next(iter(avail))
    return key, avail[key]


# ---------------------------------------------------------------- DuckDB

def _duck(path, sql, params):
    last = None
    for attempt in range(5):  # the DAG may hold the write lock for a moment
        try:
            con = duckdb.connect(path, read_only=True)
            try:
                return con.execute(sql, list(params) if params else None).df()
            finally:
                con.close()
        except duckdb.IOException as e:
            last = e
            time.sleep(0.3 * (attempt + 1))
    raise last


class Source:
    """One request's view of the data."""

    def __init__(self, source=None):
        self.key, self.path = resolve(source)

    @property
    def ok(self):
        return self.path is not None

    def q(self, sql, params=()):
        if not self.ok:
            return pd.DataFrame()
        mtime = os.path.getmtime(self.path)
        return _cached((self.path, mtime, sql, tuple(params)), 30, lambda: _duck(self.path, sql, params))

    # ------------------------------------------------------------ meta
    def meta_live(self):
        return self.key == "warehouse" and _cached(("pg_ok",), 15, _pg_ok)

    def mq(self, sql, params=()):
        if self.meta_live():
            try:
                return _cached(("pg", sql, tuple(params)), 10, lambda: _pg(sql, params))
            except Exception:
                _cache.pop(("pg_ok",), None)
        return self.q(sql, params)


def _pg_conn():
    import psycopg2
    return psycopg2.connect(host=os.getenv("META_DB_HOST", "postgres"), port=int(os.getenv("META_DB_PORT", "5432")),
                            dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"], connect_timeout=3)


def _pg_ok():
    try:
        with _pg_conn() as c, c.cursor() as cur:
            cur.execute("SELECT 1 FROM meta.pipeline_runs LIMIT 1")
        return True
    except Exception:
        return False


def _pg(sql, params):
    with _pg_conn() as c, c.cursor() as cur:
        cur.execute(sql.replace("?", "%s"), tuple(params) or None)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
