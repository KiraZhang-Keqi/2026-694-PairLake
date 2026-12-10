"""PairLake dashboard (#9): JSON API over the summary tables + the static web app in web/.

    uvicorn server:app --host 0.0.0.0 --port 8501          # in the `dashboard` container (infra/docker-compose.yml)
    open http://localhost:8501

Every endpoint takes an optional ?source=warehouse|demo (see data.py). The web app (web/index.html) owns all wording;
the API returns ids and numbers only.

Formation windows: one pair is screened once per formation window (formation_end), so a warehouse that ran several
windows (pairlake_windows, or a second window for a scenario) has one row per pair x variant x window. Endpoints that
show pair results take ?window=<formation_end>, default the earliest window; /api/meta lists the windows. DQ issues
are not tied to a window and are not filtered.

Endpoints (page -> issue)
  /api/meta        sources, variants, scenarios, refresh time       all pages
  /api/overview    headline numbers + scenario cards                Start here (#9)
  /api/story       one scenario, before vs. after                   Scenario stories (#70)
  /api/pipeline    runs, steps, issues, pass rate                   Pipeline & issues (#48), live meta
  /api/issue       one issue + its pair impact                      Pipeline & issues (#48)
  /api/pairs       all pairs + data-dependent suggestions           Pair lookup (#47)
  /api/pair        one pair across all variants                     Pair lookup (#47)
  /api/zscore      signal series of one pair for two variants       Stories + Pair lookup
"""
import json
from pathlib import Path

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from auth import configure_auth
from data import STAGES, Source

WEB = Path(__file__).resolve().parent / "web"
app = FastAPI(title="PairLake dashboard", docs_url="/api/docs", openapi_url="/api/openapi.json")
configure_auth(app)


def rec(df):
    """DataFrame -> list of dicts, NaN -> null, dates -> ISO strings."""
    if df is None or len(df) == 0:
        return []
    return json.loads(df.to_json(orient="records", date_format="iso", default_handler=str))


def day(series):
    return pd.to_datetime(series).dt.strftime("%Y-%m-%d")


def num(x):
    return None if x is None or pd.isna(x) else float(x)


def src_or_404(source):
    s = Source(source)
    if not s.ok:
        raise HTTPException(404, "no data: run `make demo-data`, or the pipeline + `make summaries`")
    return s


def windows(s):
    """Formation windows in the summaries, earliest first: formation/test dates, pairs and traded pairs."""
    w = s.q("""SELECT formation_end, min(formation_start) AS formation_start, min(test_start) AS test_start,
                      max(test_end) AS test_end, count(DISTINCT pair_id) AS pairs,
                      count(DISTINCT pair_id) FILTER (WHERE stage_reached = 'traded') AS traded
               FROM summary_variant_compare GROUP BY formation_end ORDER BY formation_end""")
    for c in ("formation_end", "formation_start", "test_start", "test_end"):
        w[c] = day(w[c]).where(w[c].notna(), None)
    return w


def pick_window(s, window):
    """The requested formation window if it exists, else the earliest; None when there are no pair results."""
    ids = windows(s).formation_end.tolist()
    return window if window in ids else (ids[0] if ids else None)


def compare(s, variant_ids=None, window=None):
    where, params = [], []
    if variant_ids:
        where.append(f"variant_id IN ({', '.join('?' for _ in variant_ids)})")
        params += list(variant_ids)
    if window:
        where.append("formation_end = CAST(? AS DATE)")
        params.append(window)
    return s.q("SELECT * FROM summary_variant_compare" + (" WHERE " + " AND ".join(where) if where else ""), params)


def impact_window(s, w, alias=""):
    """SQL condition + params limiting summary_issue_impact to window w. Rows without a window (impact written before
    formation_end existed) match every window; a summary file from before the column has no filter at all."""
    has = not s.q("""SELECT 1 FROM information_schema.columns
                     WHERE table_name = 'summary_issue_impact' AND column_name = 'formation_end'""").empty
    if not (has and w):
        return "TRUE", ()
    c = f"{alias}formation_end"
    return f"({c} IS NULL OR {c} = CAST(? AS DATE))", (w,)


def variant_order(s):
    return s.q("SELECT variant_id FROM dim_variant ORDER BY variant_key").variant_id.tolist()


# ---------------------------------------------------------------- meta + overview

@app.get("/api/status")
def status():
    """Warehouse contents for the No-data page: answers even when no source has summaries."""
    from data import status as warehouse_status
    return warehouse_status()


@app.get("/api/meta")
def meta(source: str | None = None):
    s = Source(source)
    if not s.ok:
        return {"source": None, "sources": []}
    from data import available
    r = s.q("SELECT refreshed_at FROM summary_refresh")
    present = set(s.q("SELECT DISTINCT variant_id FROM summary_variant_compare").variant_id)
    v = s.q("SELECT variant_id, source, cleaning_profile, universe_mode, split_adjust, gap_policy, ticker_mapping, "
            "dq_exclusions, description FROM dim_variant ORDER BY variant_key")
    sc = s.q("SELECT * FROM summary_scenarios ORDER BY sort")
    sc = sc[sc.before_variant.isin(present) & sc.after_variant.isin(present)]
    w = windows(s)
    return {"source": s.key, "sources": list(available()), "meta_live": bool(s.meta_live()),
            "refreshed_at": None if r.empty else str(r.refreshed_at[0]),
            "variants": rec(v[v.variant_id.isin(present)]), "scenarios": rec(sc),
            "windows": rec(w), "window": None if w.empty else w.formation_end.iloc[0]}


@app.get("/api/overview")
def overview(source: str | None = None, window: str | None = None):
    s = src_or_404(source)
    w = pick_window(s, window)
    issues = s.q("SELECT count(*) AS n, count(*) FILTER (WHERE severity = 'critical') AS crit FROM summary_issue_list")
    pairs = s.q("SELECT count(DISTINCT pair_id) AS pairs, count(DISTINCT variant_id) AS variants "
                "FROM summary_variant_compare WHERE formation_end = CAST(? AS DATE)", (w,))
    cond, p = impact_window(s, w)
    flipped = s.q(f"SELECT count(DISTINCT pair_id) FILTER (WHERE verdict_changed) AS n FROM summary_issue_impact "
                  f"WHERE {cond}", p)
    cond, p = impact_window(s, w, "i.")
    cards = s.q(f"""SELECT s.scenario_id, count(DISTINCT i.pair_id) AS affected,
                           count(DISTINCT i.pair_id) FILTER (WHERE i.verdict_changed) AS flipped
                    FROM summary_scenarios s LEFT JOIN summary_issue_impact i
                      ON i.variant_id = s.before_variant AND i.baseline_variant_id = s.after_variant AND {cond}
                    GROUP BY s.scenario_id""", p)

    # Standalone performance metrics for a single variant in the selected window.
    # The summary table uses the documented default backtest parameter set.
    standalone = None
    if int(pairs.variants[0]) == 1:
        cmp = compare(s, window=w)
        if not cmp.empty:
            standalone = {
                "variant_id": str(cmp.variant_id.iloc[0]),
                **_stats(cmp),
            }
    return {"variants": int(pairs.variants[0]), "pairs": int(pairs.pairs[0]), "issues": int(issues.n[0]),
            "critical": int(issues.crit[0]), "flipped": int(flipped.n[0] or 0),
            "standalone": standalone,
            "scenarios": {r.scenario_id: {"affected": int(r.affected), "flipped": int(r.flipped)}
                          for r in cards.itertuples()}}


# ---------------------------------------------------------------- scenario story (#70)

def _stats(df):
    t = df[df.stage_reached == "traded"]
    return {"pairs": len(df), "traded": len(t), "sharpe": num(t.sharpe.mean()), "ret": num(t.total_return.median()),
            "worst": num(df.worst_day.min()), "trades": int(t.n_trades.fillna(0).sum())}


@app.get("/api/story")
def story(scenario: str, a: str | None = None, b: str | None = None, source: str | None = None,
          window: str | None = None):
    s = src_or_404(source)
    w = pick_window(s, window)
    sc = s.q("SELECT * FROM summary_scenarios WHERE scenario_id = ?", (scenario,))
    if sc.empty:
        raise HTTPException(404, f"unknown scenario {scenario!r}")
    sc = sc.iloc[0]
    custom = bool(a and b)
    va, vb = (a, b) if custom else (sc.before_variant, sc.after_variant)
    cmp = compare(s, [va, vb], w)
    A, B = cmp[cmp.variant_id == va], cmp[cmp.variant_id == vb]

    both = A.merge(B, on=["pair_id", "formation_end"], how="outer", suffixes=("_a", "_b"))
    both["stage_a"] = both.stage_reached_a.fillna("not_in_universe")
    both["stage_b"] = both.stage_reached_b.fillna("not_in_universe")
    both["flip"] = (both.stage_a != both.stage_b) | ((both.sharpe_a * both.sharpe_b) < 0)
    both["d_sharpe"] = both.sharpe_b - both.sharpe_a

    cond, p = impact_window(s, w)
    imp = s.q(f"""SELECT pair_id, check_name, ticker, date_from, date_to, action, verdict_changed
                  FROM summary_issue_impact WHERE variant_id = ? AND baseline_variant_id = ? AND {cond}""",
              (va, vb, *p))
    checks = [c for c in (sc.checks or "").split(",") if c] if not custom else []

    # 1 what went wrong
    if len(imp):
        iss = (imp.groupby(["check_name", "ticker", "date_from", "date_to", "action"], dropna=False)
                  .agg(pairs=("pair_id", "nunique"), flips=("verdict_changed", "sum")).reset_index())
    else:
        iss = s.q("""SELECT DISTINCT check_name, ticker, date_from, date_to, action FROM summary_issue_list
                     WHERE variant_id = ? AND ticker IS NOT NULL""", (va,))
        iss["pairs"], iss["flips"] = 0, 0
    if checks:
        iss = iss[iss.check_name.isin(checks)]
    after = s.q("SELECT DISTINCT check_name, ticker, date_from, action FROM summary_issue_list WHERE variant_id = ?",
                (vb,))
    if len(iss):
        iss["date_from"], iss["date_to"] = day(iss.date_from), day(iss.date_to.fillna(iss.date_from))
        after["d"] = day(after.date_from)
        same = {(r.check_name, r.ticker, r.d): r.action for r in after.itertuples()}
        other = {r.ticker: (r.action, r.check_name) for r in after.itertuples()}
        iss["after_action"] = [same.get((r.check_name, r.ticker, r.date_from)) or (other.get(r.ticker) or (None,))[0]
                               for r in iss.itertuples()]
        iss["after_check"] = [None if (r.check_name, r.ticker, r.date_from) in same else
                              (other.get(r.ticker) or (None, None))[1] for r in iss.itertuples()]
        iss = iss.sort_values(["flips", "pairs"], ascending=False)

    # 2 funnel
    funnel = {side: {st: int((df.stage_rank >= k).sum()) for k, st in enumerate(STAGES, 1)}
              for side, df in (("a", A), ("b", B))}

    # 3 flips
    if len(imp):
        imp["d"] = day(imp.date_from)
        causes = imp.groupby("pair_id").apply(
            lambda g: [{"check": r.check_name, "ticker": r.ticker, "date": r.d}
                       for r in g.drop_duplicates(["check_name", "ticker", "d"]).itertuples()],
            include_groups=False).to_dict()
    else:
        causes = {}
    cols = ["pair_id", "stage_a", "stage_b", "sharpe_a", "sharpe_b", "total_return_a", "total_return_b", "d_sharpe"]
    flips = both[both.flip][cols].copy()
    flips["causes"] = flips.pair_id.map(lambda p: causes.get(p, []))
    moved = both[~both.flip & both.d_sharpe.notna()][cols].copy()
    moved = moved.reindex(moved.d_sharpe.abs().sort_values(ascending=False).index).head(8)
    moved["causes"] = moved.pair_id.map(lambda p: causes.get(p, []))

    # 4 close-up candidates: pairs with signals, scenario focus first
    sig = set(s.q("SELECT DISTINCT pair_id FROM summary_pair_zscore WHERE variant_id IN (?, ?)", (va, vb)).pair_id)
    focus = [p for p in (sc.focus_pairs or "").split(",") if p in sig] if not custom else []
    rest = sorted(p for p in set(both[both.flip | (both.d_sharpe.abs() > 0.2)].pair_id) & sig if p not in focus)

    return {"scenario": rec(sc.to_frame().T)[0], "a": va, "b": vb, "custom": custom,
            "stats": {"a": _stats(A), "b": _stats(B)}, "n_flip": int(both.flip.sum()),
            "touched": int(imp.pair_id.nunique()) if len(imp) else 0,
            "issues": rec(iss), "funnel": funnel, "flips": rec(flips), "moved": rec(moved),
            "closeup": focus + rest}


# ---------------------------------------------------------------- pairs (#47)

@app.get("/api/pairs")
def pairs(source: str | None = None, window: str | None = None):
    s = src_or_404(source)
    cmp = compare(s, window=pick_window(s, window))
    n_var = cmp.variant_id.nunique()
    pp = cmp.groupby("pair_id").agg(stages=("stage_reached", "nunique"), n=("variant_id", "nunique"),
                                    smin=("sharpe", "min"), smax=("sharpe", "max")).reset_index()
    pp["depends"] = (pp.stages > 1) | ((pp.smin < 0) & (pp.smax > 0)) | (pp.n < n_var)
    pp["spread"] = (pp.smax - pp.smin).fillna(0) + pp.stages
    return {"pairs": sorted(cmp.pair_id.unique()),
            "suggest": pp[pp.depends].sort_values("spread", ascending=False).pair_id.tolist()}


def _pair_issues(s, pair):
    df = s.q("""SELECT DISTINCT event_date, ticker, check_name, severity, action, variant_id
                FROM summary_pair_audit WHERE pair_id = ? AND event_type = 'dq_issue'
                ORDER BY event_date, ticker""", (pair,))
    if len(df):  # checks without a date range (e.g. security_unknown) -> null, not NaN (invalid JSON)
        df["event_date"] = day(df.event_date).where(df.event_date.notna(), None)
    return df


@app.get("/api/pair")
def pair(id: str = Query(..., description="pair_id, e.g. AMD:AVGO"), source: str | None = None,
         window: str | None = None):
    s = src_or_404(source)
    w = pick_window(s, window)
    pc = s.q("SELECT * FROM summary_variant_compare WHERE pair_id = ? AND formation_end = CAST(? AS DATE)", (id, w))
    if pc.empty:
        other = s.q("SELECT count(*) AS n FROM summary_variant_compare WHERE pair_id = ?", (id,)).n[0]
        raise HTTPException(404, f"pair {id!r} was not screened in this formation window" if other
                            else f"unknown pair {id!r}")
    order = variant_order(s)
    present = set(compare(s, window=w).variant_id)
    variants = [v for v in order if v in present]
    pcv = pc.set_index("variant_id")
    verdicts = []
    for v in variants:
        if v not in pcv.index:
            verdicts.append({"variant": v, "stage": "not_in_universe", "rank": 0})
            continue
        x = pcv.loc[v]
        verdicts.append({"variant": v, "stage": x.stage_reached, "rank": int(x.stage_rank),
                         "reason": x.reject_detail if isinstance(x.reject_detail, str) else None,
                         "corr": num(x["corr"]), "p": num(x.coint_pvalue), "sharpe": num(x.sharpe),
                         "ret": num(x.total_return), "trades": None if pd.isna(x.n_trades) else int(x.n_trades),
                         "worst": num(x.worst_day), "corr_threshold": num(x.corr_threshold),
                         "coint_threshold": num(x.coint_threshold)})
    iss = _pair_issues(s, id)
    groups = []
    if len(iss):
        for (d, t, c, sev, act), g in iss.groupby(["event_date", "ticker", "check_name", "severity", "action"],
                                                  dropna=False):
            d, t, c, sev, act = (None if pd.isna(x) else x for x in (d, t, c, sev, act))  # groupby keeps NaN keys
            groups.append({"date": d, "ticker": t, "check": c, "severity": sev, "action": act,
                           "variants": sorted(x for x in g.variant_id.dropna().unique())})
    sig = s.q("SELECT DISTINCT variant_id FROM summary_pair_zscore WHERE pair_id = ?", (id,)).variant_id.tolist()
    sig = [v for v in variants if v in sig]
    sh = pcv.sharpe.reindex(sig)
    if len(sig) > 1 and sh.notna().sum() > 1 and sh.max() != sh.min():
        da, db = sh.idxmax(), sh.idxmin()
    else:
        da, db = (sig[0], sig[-1]) if sig else (None, None)
    thresholds = {k: num(pc[k].dropna().iloc[0]) if pc[k].notna().any() else None
                  for k in ("corr_threshold", "coint_threshold")}
    return {"pair": id, "sector": pc.sector.iloc[0], **thresholds, "variants": variants, "verdicts": verdicts,
            "issues": groups,
            "signal_variants": sig, "default_a": da, "default_b": db}


@app.get("/api/zscore")
def zscore(pair: str, a: str, b: str, source: str | None = None, window: str | None = None):
    s = src_or_404(source)
    win = windows(s)
    w = win[win.formation_end == pick_window(s, window)]
    lo, hi = (w.test_start.iloc[0], w.test_end.iloc[0]) if len(w) and w.test_start.iloc[0] else ("0001-01-01", "9999-12-31")
    z = s.q("""SELECT variant_id, trade_date, zscore, signal, position FROM summary_pair_zscore
               WHERE pair_id = ? AND variant_id IN (?, ?) AND trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
               ORDER BY trade_date""", (pair, a, b, lo, hi))
    if len(z):
        z["trade_date"] = day(z.trade_date)
    iss = _pair_issues(s, pair)
    marks = []
    if len(z) and len(iss):
        lo, hi = z.trade_date.min(), z.trade_date.max()
        m = iss[(iss.event_date >= lo) & (iss.event_date <= hi)].drop_duplicates(["event_date", "ticker", "check_name"])
        marks = [{"date": r.event_date, "ticker": r.ticker, "check": r.check_name} for r in m.itertuples()]
    return {"rows": rec(z), "issues": marks}


# ---------------------------------------------------------------- pipeline (#48)

STEPS = [  # DAG order; a task belongs to the first step whose prefix it starts with
    ("ingest", ("ingest", "prices_", "securities", "corporate_actions", "ticker_changes")),
    ("clean", ("clean_prices",)),
    ("adjust", ("adjust_prices", "calendar")),
    ("load_prices", ("init_db", "load_prices")),
    ("pairs", ("pairs", "pair_", "run_variant_")),   # pair_variants.py, run by Airflow task run_variant_<id>
    ("load_curated", ("load_curated",)),
    ("impact", ("dq_impact",)),
    ("refresh", ("refresh_summaries",)),
]


def same_job(task_id):
    """One key per job, so a later run replaces an earlier one in "latest run per task".

    pairlake_variants run ids carry the Airflow run id, which ends up after a dot in task_id
    (load_curated_<id>.manual__...): drop it. The Airflow task run_variant_<id> runs pair_variants.py,
    which logs its own run as pair_variants.
    """
    base = str(task_id or "").split(".", 1)[0]
    return "pair_variants" if base.startswith("run_variant_") else base


def step_of(task_id):
    t = (task_id or "").lower()
    return next((sid for sid, pre in STEPS if t.startswith(pre)), "other")


ISSUES_SQL = """
    SELECT c.result_id AS issue_id, c.run_id, c.variant_id, c.dataset_id, c.check_name, c.severity, c.action,
           c.rows_checked, c.rows_failed, c.ticker, c.date_from, c.date_to, CAST(c.detail AS VARCHAR) AS detail,
           c.quarantine_path, c.checked_at, r.task_id,
           coalesce(i.pairs, 0) AS affected_pairs, coalesce(i.flips, 0) AS verdict_changes
    FROM meta.dq_check_results c
    LEFT JOIN meta.pipeline_runs r ON r.run_id = c.run_id
    LEFT JOIN (SELECT issue_id, count(DISTINCT pair_id) AS pairs,
                      count(DISTINCT CASE WHEN verdict_changed THEN pair_id END) AS flips
               FROM meta.dq_issue_impact GROUP BY issue_id) i ON i.issue_id = c.result_id
    WHERE NOT c.passed"""


@app.get("/api/pipeline")
def pipeline(variant: str | None = None, run_day: str | None = None, latest: bool = True,
             source: str | None = None):
    s = src_or_404(source)
    runs = s.mq("""SELECT run_id, task_id, variant_id, logical_date, started_at, ended_at, status, rows_in,
                          rows_out, rows_quarantined, error
                   FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 2000""")
    if runs.empty:
        return {"runs": [], "steps": [], "issues": [], "passrate": [], "kpis": None, "live": s.meta_live()}
    issues = s.mq(ISSUES_SQL)
    checks = s.mq("""SELECT run_id, dataset_id, CAST(min(checked_at) AS DATE) AS day, bool_and(passed) AS passed
                     FROM meta.dq_check_results GROUP BY run_id, dataset_id, check_name""")
    runs["started_at"] = pd.to_datetime(runs.started_at)
    runs["day"] = runs.started_at.dt.strftime("%Y-%m-%d")
    filters = {"variants": sorted(runs.variant_id.dropna().unique()), "days": sorted(runs.day.unique())[::-1]}
    r = runs
    if variant:
        r = r[r.variant_id == variant]
    if run_day:
        r = r[r.day == run_day]
    keep = set(r.sort_values("started_at").groupby("task_id").run_id.last()) if latest else set(r.run_id)
    if latest:  # a failure that a later retry or rerun fixed is no longer a problem
        last = (r.assign(job=r.task_id.map(same_job)).sort_values("started_at")
                .groupby(["job", "variant_id"], dropna=False).tail(1).index)
        r = r[r.index.isin(last)]  # keeps newest-first order
    i = issues[issues.run_id.isin(keep)]
    if variant:
        i = i[(i.variant_id == variant) | i.variant_id.isna()]
    r = r.assign(step=r.task_id.map(step_of),
                 duration_s=(pd.to_datetime(r.ended_at) - r.started_at).dt.total_seconds())
    i = i.assign(step=i.task_id.map(step_of))

    steps = []
    for sid, _ in STEPS:
        rs, is_ = r[r.step == sid], i[i.step == sid]
        steps.append({"id": sid, "runs": len(rs), "bad": int(rs.status.isin(["failed", "blocked"]).sum()),
                      **{sev: int((is_.severity == sev).sum()) for sev in ("critical", "major", "minor")}})
    bad = r[r.status.isin(["failed", "blocked"])]
    kpis = {"runs": len(r), "bad": len(bad), "issues": len(i),
            "by_severity": {sev: int((i.severity == sev).sum()) for sev in ("critical", "major", "minor")},
            "quarantined": int(r.rows_quarantined.fillna(0).sum()),
            "latest_problem": rec(bad.head(1)[["task_id", "status", "error"]])[0] if len(bad) else None}

    ch = checks[checks.run_id.isin(set(r.run_id))].copy()
    passrate = []
    if len(ch):
        ch["layer"] = ch.dataset_id.str.split(".").str[0].replace({"wh": "warehouse"})
        ch["day"] = day(ch.day)
        d = ch.groupby(["day", "layer"]).agg(checks=("passed", "size"), passed=("passed", "sum")).reset_index()
        d["rate"] = d.passed / d.checks
        passrate = rec(d)

    order = {"critical": 0, "major": 1, "minor": 2}
    i = i.assign(_o=i.severity.map(order)).sort_values(["_o", "verdict_changes", "affected_pairs"],
                                                       ascending=[True, False, False])
    i["date_from"], i["date_to"] = day(i.date_from), day(i.date_to)
    icols = ["issue_id", "severity", "check_name", "ticker", "date_from", "date_to", "action", "variant_id",
             "dataset_id", "task_id", "rows_failed", "affected_pairs", "verdict_changes"]
    rcols = ["status", "task_id", "variant_id", "started_at", "duration_s", "rows_in", "rows_out", "rows_quarantined",
             "error"]
    return {"live": s.meta_live(), "filters": filters, "kpis": kpis, "steps": steps, "issues": rec(i[icols]),
            "passrate": passrate,
            # show load_curated_<id>, not load_curated_<id>.manual__... (Airflow run id in pairlake_variants run ids)
            "runs": rec(r.assign(task_id=r.task_id.map(lambda t: str(t).split(".", 1)[0] if t else t))[rcols].head(300))}


@app.get("/api/issue")
def issue(id: int, source: str | None = None, window: str | None = None):
    s = src_or_404(source)
    it = s.mq(ISSUES_SQL + " AND c.result_id = ?", (id,))
    if it.empty:
        raise HTTPException(404, f"unknown issue {id}")
    it["date_from"], it["date_to"] = day(it.date_from), day(it.date_to)
    imp = s.mq("SELECT * FROM meta.dq_issue_impact WHERE issue_id = ? ORDER BY verdict_changed DESC, pair_id", (id,))
    if "formation_end" in imp and imp.formation_end.notna().any():   # live meta may predate the column
        w = pick_window(s, window)
        imp = imp[imp.formation_end.isna() | (day(imp.formation_end) == w)]
    imp = imp[["pair_id", "variant_id", "baseline_variant_id", "stage_affected", "stage_before", "stage_after",
               "sharpe_before", "sharpe_after", "verdict_changed"]]
    x = rec(it)[0]
    pairs_ = imp.pair_id.unique().tolist() if len(imp) else (
        s.q("SELECT DISTINCT pair_id FROM summary_variant_compare WHERE ? IN (ticker_a, ticker_b) ORDER BY 1",
            (x["ticker"],)).pair_id.tolist() if x.get("ticker") else [])
    try:
        x["detail"] = json.loads(x["detail"]) if x.get("detail") else None
    except ValueError:
        pass
    return {"issue": x, "impact": rec(imp), "pairs": pairs_}


# ---------------------------------------------------------------- static web app

@app.exception_handler(HTTPException)
def http_error(_, exc):
    return JSONResponse({"error": exc.detail}, status_code=exc.status_code)


app.mount("/static", StaticFiles(directory=WEB), name="static")


@app.get("/{path:path}", include_in_schema=False)
def spa(path: str):
    return FileResponse(WEB / "index.html")
