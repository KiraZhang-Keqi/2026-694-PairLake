/* PairLake dashboard (#9). Vanilla JS, hash routes:
 *   #/                 Start here
 *   #/stories/<id>     Scenario stories (#70)
 *   #/pipeline         Pipeline & issues (#48)
 *   #/pair/<A:B>       Pair lookup (#47)
 * All wording lives here; the API (server.py) returns ids and numbers. */
"use strict";

// ------------------------------------------------------------------ labels
const VARIANT = {
  yf_raw_survivors: "Naive loader (no fixes)",
  yf_splitadj_survivors: "Split-adjusted only",
  yf_clean_survivors: "Fully cleaned",
  yf_clean_pit: "Cleaned + delisted stocks kept",
  tiingo_clean_survivors: "Cleaned, Tiingo as source",
  tiingo_clean_pit: "Cleaned, Tiingo, delisted stocks kept",
};
const CHECK = {
  price_jump: "Price jump / split", missing_days: "Missing trading days", ticker_change: "Ticker change (FB → META)",
  universe_filter: "Stock left out of the universe", after_delist: "Prices after delisting",
  source_disagreement: "Two sources disagree", security_resolved: "Unknown security", date_resolved: "Unknown date",
  unique_key: "Duplicate rows", sector_coverage: "Sector missing", security_unknown: "Ticker not in security master",
  delisted_price_coverage: "No prices for a delisted stock",
  corporate_action: "Split / spin-off adjustment", missing_days_pct: "Too many missing days",
  row_count_gt: "Empty dataset",
};
const STAGE = { same_sector: "Same sector", correlated: "Correlated", cointegrated: "Cointegrated", traded: "Traded",
  not_in_universe: "Not in universe" };
const GATE = { same_sector: "Same sector", correlated: "Passed correlation", cointegrated: "Passed cointegration",
  traded: "Traded" };
const ACTION = { block: "Blocked", quarantine: "Quarantined", fix: "Fixed", warn: "Warned only" };
const ACTION_MEANS = { block: "the load was stopped", quarantine: "the bad rows were moved aside",
  fix: "the pipeline corrected the data", warn: "logged, but the data was used as is" };
const SEVS = ["critical", "major", "minor"];
const SCENARIO = { split: "Stock split", ticker: "Ticker change", gaps: "Missing days", survivorship: "Delisted stocks",
  source: "Data source", hero: "All controls combined" };
const STEPS = {
  ingest: ["1", "Download prices"], clean: ["2", "Clean"], adjust: ["3", "Adjust + check"],
  load_prices: ["4", "Load warehouse"], pairs: ["5", "Find + test pairs"], load_curated: ["6", "Load pair results"],
  impact: ["7", "Link issues → pairs"], refresh: ["8", "Refresh dashboard"],
};
const LAYER_COLORS = { raw: "#2a78d6", staging: "#eb6834", curated: "#1baf7a", warehouse: "#6250d6" };

const vname = (v) => VARIANT[v] || v;
const cname = (c) => CHECK[c] || c;
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const fmt = (x, d = 2) => (x == null || Number.isNaN(x) ? "–" : Number(x).toFixed(d));
const pct = (x, d = 1) => (x == null || Number.isNaN(x) ? "–" : `${x >= 0 ? "+" : ""}${(100 * x).toFixed(d)}%`);
const int = (x) => (x == null ? "–" : Number(x).toLocaleString("en-US"));
const plural = (n, w) => `${n} ${w}${n === 1 ? "" : "s"}`;
const sevBadge = (s) => (s ? `<span class="tag sev ${s}">${s[0].toUpperCase() + s.slice(1)}</span>` : "");
const actBadge = (a) => (a ? `<span class="tag t-${a}">${esc(ACTION[a] || a)}</span>` : "");
const tag = (cls, text) => `<span class="tag ${cls}">${text}</span>`;
const signed = (x, d = 2) => (x == null || Number.isNaN(x) ? "–" : `${x > 0 ? "+" : ""}${Number(x).toFixed(d)}`);
const tone = (x) => (x == null || Number.isNaN(x) || x === 0 ? "" : x > 0 ? "up" : "dn");

// reject_detail comes in two spellings: the contract / mock data (`corr 0.29 < 0.50`) and the Spark pair jobs
// (`corr=0.7105187518405075, required=0.8`); both are rounded here.
function reason(detail) {
  if (!detail) return "passed every gate";
  const n = (x, d) => Number(x).toFixed(d);
  return detail
    .replace(/n_obs (\d+) < (\d+)/, "only $1 days of history (needs $2)")
    .replace(/aligned price days=(\d+), valid paired returns=(\d+), required=(\d+)/,
      (_, days, rets, need) => `only ${rets} paired returns of history (needs ${need})`)
    .replace(/corr (-?[\d.]+) < ([\d.]+)/, (_, c, t) => `correlation ${n(c, 2)} is below ${n(t, 2)}`)
    .replace(/corr=(-?[\d.]+), required=([\d.]+)/, (_, c, t) => `correlation ${n(c, 2)} is below ${n(t, 2)}`)
    .replace(/coint p ([\d.]+) ≥ ([\d.]+)/, (_, p, t) => `not cointegrated (p-value ${n(p, 3)}, needs < ${t})`)
    .replace(/coint p=([\d.]+), required < ([\d.]+)/, (_, p, t) => `not cointegrated (p-value ${n(p, 3)}, needs < ${t})`)
    .replace(/no entry with .*/, "no trade signal in the test period");
}

// ------------------------------------------------------------------ state + api
const state = { source: localGet("source"), window: localGet("window"), meta: null };
function localGet(k) { try { return localStorage.getItem(`pairlake.${k}`); } catch { return null; } }
function localSet(k, v) { try { v == null ? localStorage.removeItem(`pairlake.${k}`) : localStorage.setItem(`pairlake.${k}`, v); } catch { /* private mode */ } }

async function api(path, params = {}) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v != null && v !== "") q.set(k, v);
  if (state.source) q.set("source", state.source);
  if (state.window && !q.has("window")) q.set("window", state.window);
  const res = await fetch(`/api/${path}?${q}`);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}

// ------------------------------------------------------------------ building blocks
const $app = () => document.getElementById("app");

function header({ crumb, title, lead }) {
  return `<div class="ph"><div>${crumb ? `<div class="crumb">${crumb}</div>` : ""}<h1>${title}</h1>${lead ? `<p>${lead}</p>` : ""}</div></div>`;
}

function section(n, title, text, right = "") {
  return `<div class="panel-h"><h2><span class="num">Exhibit ${n}</span> ${title}</h2>${right ? `<span class="right">${right}</span>` : ""}</div>${text ? `<p class="panel-note">${text}</p>` : ""}`;
}

function panel(title, body, right = "") {
  return `<div class="panel"><div class="panel-h"><h3>${title}</h3>${right ? `<span class="right">${right}</span>` : ""}</div>${body}</div>`;
}

function table(cols, rows, { empty = "Nothing to show.", rowAttr } = {}) {
  if (!rows.length) return `<div class="table-wrap"><div class="empty">${empty}</div></div>`;
  return `<div class="table-wrap"><table><thead><tr>${cols.map((c) => `<th class="${c.num ? "num" : ""}">${c.label}</th>`).join("")}</tr></thead>
    <tbody>${rows.map((r, i) => `<tr ${rowAttr ? rowAttr(r, i) : ""}>${cols.map((c) => `<td class="${c.num ? "num" : ""}${c.nowrap ? " nowrap" : ""}">${c.html ? c.html(r) : esc(r[c.key] ?? "–")}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}

function infoTip(text) { return `<span class="fn" title="${esc(text)}">*</span>`; }

function stat(label, value, sub, tip) {
  return `<div class="kpi"><div class="l">${label}${tip ? infoTip(tip) : ""}</div><div class="v">${value}</div>${sub ? `<div class="s">${sub}</div>` : ""}</div>`;
}
const kpis = (cells) => `<div class="kpis" style="--n:${cells.length}">${cells.join("")}</div>`;

// before -> after metrics as one compact table; the change column is signed and colored
function compareTable(rows) {
  const change = (a, b, f) => {
    let d = a != null && b != null ? b - a : null;
    if (d != null && Math.abs(d) < 0.0005) d = 0;
    if (d == null) return `<span class="muted">–</span>`;
    if (d === 0) return `<span class="muted">unch.</span>`;
    const txt = f === pct ? `${(100 * d).toFixed(1)} pts` : f === int ? `${Math.abs(d)}` : Math.abs(d).toFixed(2);
    return `<span class="${tone(d)}">${d > 0 ? "▲" : "▼"} ${f === pct ? (d > 0 ? "+" : "") + txt : txt}</span>`;
  };
  return `<div class="table-wrap"><table class="cmp"><thead><tr><th>Metric</th><th class="num"><span class="vchip">Before</span></th>
    <th class="num"><span class="vchip b">After</span></th><th class="num">Change</th></tr></thead><tbody>
    ${rows.map(([label, a, b, f, tip]) => `<tr><td>${label}${tip ? " " + infoTip(tip) : ""}</td><td class="num">${f(a)}</td>
      <td class="num"><b>${f(b)}</b></td><td class="num">${change(a, b, f)}</td></tr>`).join("")}</tbody></table></div>`;
}

// ------------------------------------------------------------------ charts (Vega-Lite)
function css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }
function vlConfig() {
  const text2 = css("--text-2"), muted = css("--muted"), border = css("--border"), strong = css("--border-strong");
  return {
    background: null, font: css("--font"), view: { stroke: null },
    axis: { labelColor: muted, titleColor: muted, gridColor: border, domain: true, domainColor: css("--rule"),
      tickColor: strong, tickSize: 4, labelFontSize: 11, titleFontSize: 10.5, titleFontWeight: 600, labelPadding: 5 },
    axisY: { domain: false, ticks: false },
    legend: { labelColor: text2, titleColor: muted, labelFontSize: 11.5, symbolType: "square", symbolSize: 80, orient: "top",
      direction: "horizontal", labelLimit: 360, offset: 10 },
    text: { color: text2 }, header: { labelColor: text2 },
  };
}
async function draw(el, spec) {
  if (!el) return;
  spec = { $schema: "https://vega.github.io/schema/vega-lite/v5.json", width: "container", config: vlConfig(), ...spec };
  try { await vegaEmbed(el, spec, { actions: false, renderer: "svg" }); }
  catch (e) { el.innerHTML = `<div class="empty">Chart failed: ${esc(e.message)}</div>`; }
}
const AB = (a, b) => ({ domain: [vname(a), vname(b)], range: [css("--a"), css("--b")] });

function funnelSpec(f, a, b) {
  const rows = [];
  for (const [side, v] of [["a", a], ["b", b]]) for (const g of ["correlated", "cointegrated", "traded"])
    rows.push({ variant: vname(v), gate: GATE[g], pairs: f[side][g] });
  const order = ["Passed correlation", "Passed cointegration", "Traded"];
  return {
    data: { values: rows }, height: 210,
    encoding: {
      y: { field: "gate", type: "nominal", sort: order, title: null, axis: { labelFontSize: 12, labelColor: css("--text-2") } },
      yOffset: { field: "variant", sort: [vname(a), vname(b)] },
      x: { field: "pairs", type: "quantitative", title: "Pairs that get through this gate", axis: { tickMinStep: 1, format: "d" } },
      color: { field: "variant", type: "nominal", title: null, scale: AB(a, b), sort: [vname(a), vname(b)] },
      tooltip: [{ field: "variant", title: "Version" }, { field: "gate", title: "Gate" }, { field: "pairs", title: "Pairs" }],
    },
    layer: [
      { mark: { type: "bar", height: { band: 0.8 } } },
      { mark: { type: "text", align: "left", dx: 5, fontSize: 11, fontWeight: 700, font: css("--mono") },encoding: { text: { field: "pairs" }, color: { value: css("--text-2") } } },
    ],
  };
}

function zSpecs(rows, issues, a, b) {
  const data = rows.map((r) => ({ ...r, variant: vname(r.variant_id), z: Math.max(-6, Math.min(6, r.zscore ?? NaN)) }))
    .filter((r) => !Number.isNaN(r.z));
  const color = { field: "variant", type: "nominal", title: null, scale: AB(a, b), sort: [vname(a), vname(b)] };
  const x = { field: "trade_date", type: "temporal", title: null, axis: { format: "%b %Y", labelAngle: 0, tickCount: "month" } };
  const hover = { name: "hover", select: { type: "point", fields: ["trade_date"], nearest: true, on: "pointerover", clear: "pointerout" } };
  const marks = issues.map((m) => ({ ...m, what: `${cname(m.check)} · ${m.ticker}` }));
  const zchart = {
    height: 290,
    layer: [
      { data: { values: [{ y: -2 }, { y: 2 }] }, mark: { type: "rule", strokeDash: [4, 4], color: css("--muted"), opacity: 0.7 }, encoding: { y: { field: "y", type: "quantitative" } } },
      { data: { values: data }, mark: { type: "line", strokeWidth: 1.5 },
        encoding: { x, y: { field: "z", type: "quantitative", title: "z-score of the price gap" }, color } },
      { data: { values: data }, mark: { type: "rule", color: css("--muted") }, params: [hover],
        encoding: { x, opacity: { condition: { param: "hover", empty: false, value: 0.8 }, value: 0 },
          tooltip: [{ field: "trade_date", type: "temporal", title: "Date", format: "%Y-%m-%d" }, { field: "variant", title: "Version" },
            { field: "zscore", title: "z-score", format: ".2f" }, { field: "signal", title: "Signal" }, { field: "position", title: "Position" }] } },
      { data: { values: data }, mark: { type: "point", filled: true, size: 70 },
        encoding: { x, y: { field: "z", type: "quantitative" }, color: { ...color, legend: null },
          opacity: { condition: { param: "hover", empty: false, value: 1 }, value: 0 } } },
    ],
  };
  if (marks.length) {
    zchart.layer.push(
      { data: { values: marks }, mark: { type: "rule", color: css("--critical"), strokeWidth: 2, strokeDash: [3, 3] },
        encoding: { x: { field: "date", type: "temporal" }, tooltip: [{ field: "date", title: "Date" }, { field: "what", title: "Data issue" }] } },
      { data: { values: marks }, mark: { type: "text", align: "left", dx: 4, dy: 2, baseline: "top", color: css("--critical"), fontWeight: 700, fontSize: 10.5, font: css("--mono") },
        encoding: { x: { field: "date", type: "temporal" }, y: { value: 2 }, text: { field: "ticker" } } });
  }
  const pos = {
    height: 90, data: { values: rows.map((r) => ({ ...r, variant: vname(r.variant_id) })) },
    mark: { type: "line", strokeWidth: 1.5, interpolate: "step-after" },
    encoding: { x, color: { ...color, legend: null },
      y: { field: "position", type: "quantitative", title: "Position", scale: { domain: [-1.3, 1.3] },
        axis: { values: [-1, 0, 1], labelExpr: "datum.value == 1 ? 'long' : datum.value == -1 ? 'short' : 'flat'" } },
      tooltip: [{ field: "trade_date", type: "temporal", title: "Date", format: "%Y-%m-%d" }, { field: "variant", title: "Version" }, { field: "position", title: "Position" }] },
  };
  return { zchart, pos };
}

async function closeup(container, pair, a, b) {
  container.innerHTML = `<div class="card chart-card"><div class="chart" id="zc"></div><div class="chart" id="pc"></div>
    <p class="chart-note">Dashed grey at ±2: entry thresholds. Dashed red: data issues on either leg.
    Lower panel: position held (long / short the spread, or flat). Where one color shows, both versions are identical.</p></div>`;
  const z = await api("zscore", { pair, a, b });
  if (!z.rows.length) { container.innerHTML = `<div class="table-wrap"><div class="empty">No trading signal for this pair.</div></div>`; return; }
  const { zchart, pos } = zSpecs(z.rows, z.issues, a, b);
  await draw(container.querySelector("#zc"), zchart);
  await draw(container.querySelector("#pc"), pos);
}

// ------------------------------------------------------------------ shared: pipeline step status
function stepState(s) {
  if (s.bad || s.critical) return ["var(--critical)", "critical", "Attention"];
  if (s.major) return ["var(--serious)", "major", "Issues caught"];
  if (s.minor) return ["var(--warning)", "minor", "Issues caught"];
  if (s.runs) return ["var(--good)", "t-ok", "Healthy"];
  return ["var(--border-strong)", "", "Not run"];
}
const CONTROL = { split: "Split adjustment", ticker: "Ticker mapping (SCD2)", gaps: "Gap fill + DQ exclusions",
  survivorship: "Point-in-time universe", source: "Second-source cross-check", hero: "All controls" };
const materiality = (c) => (c.flipped >= 3 ? ["critical", "High"] : c.flipped > 0 ? ["major", "Medium"] : c.affected > 0 ? ["minor", "Low"] : ["", "None"]);
const share = (x, d = 0) => {
  if (x == null || Number.isNaN(x)) return "–";
  const p = 100 * x;
  if (p !== 0 && Math.abs(p) < 1) return Math.abs(p) < 0.01 ? "<0.01%" : `${p.toFixed(2)}%`;  // 11 of 7,489 = 0.15%, not 0%
  return `${p.toFixed(d)}%`;
};
const SAME = 0.005;  // Sharpe changes below this print as "unchanged" (they round to 0.00)

// ------------------------------------------------------------------ page: summary
async function pageHome() {
  const sc = state.meta.scenarios;
  const hasHero = sc.some((s) => s.scenario_id === "hero");
  const [o, h, p] = await Promise.all([
    api("overview"),
    hasHero ? api("story", { scenario: "hero" }) : Promise.resolve(null),
    api("pipeline", { latest: true }).catch(() => null),
  ]);
  const A = h?.stats.a, B = h?.stats.b, k = p?.kpis;
  const standalone = !hasHero && o.variants === 1 ? o.standalone : null;
  const hasComparisons = sc.length > 0;
  const dS = A?.sharpe != null && B?.sharpe != null ? B.sharpe - A.sharpe : null;
  const edgeGone = A?.sharpe > 0 && B?.sharpe != null && B.sharpe <= 0;
  const atRisk = o.pairs ? o.flipped / o.pairs : null;

  const take = [];
  if (dS != null && Math.abs(dS) < SAME) take.push(`Data controls leave the avg. Sharpe of traded pairs unchanged at <b>${fmt(B.sharpe)}</b>: the cleaning changes individual pair decisions, not the book's average.`);
  else if (dS != null) take.push(`Avg. Sharpe of traded pairs moves from <b>${fmt(A.sharpe)}</b> to <b>${fmt(B.sharpe)}</b> once all data controls apply${edgeGone
    ? `; <b class="dn">the uncontrolled edge does not survive</b>.` : A.sharpe > 0 ? ` (${share(dS / A.sharpe)}).` : "."}`);
  if (standalone) {
    take.push(`<b>${int(standalone.traded)} of ${int(standalone.pairs)}</b> pairs were traded for <b>${esc(standalone.variant_id)}</b>, with mean Sharpe <b>${fmt(standalone.sharpe)}</b> using the default backtest parameters.`);
  }
  if (hasComparisons) {
    take.push(`<b>${o.flipped} of ${o.pairs}</b> pairs (${share(atRisk)}) change trade decision depending on data handling.`);
  } else {
    take.push("Data-quality impact on trading decisions has not been evaluated across data versions.");
  }
  take.push(`<b>${int(o.issues)}</b> DQ issues logged (${o.critical} critical)${k ? `; <b>${int(k.quarantined)}</b> rows quarantined; ${k.bad ? `<b class="dn">${k.bad}</b> ${k.bad === 1 ? "run" : "runs"} failed or blocked` : "no failed runs"}` : ""}.`);

  const risks = sc.filter((s) => s.scenario_id !== "hero")
    .map((s) => ({ ...s, c: o.scenarios[s.scenario_id] || { affected: 0, flipped: 0 } }))
    .sort((x, y) => y.c.flipped - x.c.flipped || y.c.affected - x.c.affected);
  const sources = [...new Set(state.meta.variants.map((v) => v.source).filter(Boolean))];

  $app().innerHTML = `
    ${header({ crumb: "Summary", title: "Research data integrity", lead: hasComparisons ? "Effect of data controls on the pairs research book." : "Research results for the selected formation window." })}
    <div data-tour="takeaways">${panel("Key takeaways", `<div class="answer"><ul class="bl">${take.map((b) => `<li>${b}</li>`).join("")}</ul></div>`,
      hasHero ? `<a href="#/stories/hero">Full impact analysis</a>` : "")}</div>
    <div style="margin-top:22px" data-tour="kpis">${kpis([
      stat("Avg. Sharpe, uncontrolled", A ? fmt(A.sharpe) : "–", hasComparisons ? "naive vendor feed" : "Not evaluated"),
      stat(standalone ? "Avg. Sharpe, selected variant" : "Avg. Sharpe, controlled",
        B ? fmt(B.sharpe) : standalone ? fmt(standalone.sharpe) : "–",
        standalone ? esc(standalone.variant_id) : dS == null ? "" : Math.abs(dS) < SAME ? "unchanged" : `<span class="${tone(dS)}">Δ ${signed(dS)}</span>`),
      stat("Decisions at risk",
        hasComparisons ? `${o.flipped}<span class="muted" style="font-size:16px;font-weight:500"> / ${o.pairs}</span>` : "Not evaluated",
        hasComparisons ? `${share(atRisk)} of pairs` : "Requires comparison variants",
        "Pair reaches a different gate, or its backtest changes sign, between data versions"),
      stat("Pairs traded", B ? int(B.traded) : standalone ? int(standalone.traded) : "–",
        A ? `${int(A.traded)} uncontrolled` : standalone ? esc(standalone.variant_id) : ""),
      stat("DQ issues", int(o.issues), `${o.critical} critical`),
      stat("Rows quarantined", k ? int(k.quarantined) : "–", k ? (k.bad ? `<span class="dn">${plural(k.bad, "run")} failed / blocked</span>` : "0 runs failed") : ""),
    ])}</div>

    <div class="grid g-main" style="margin-top:28px">
      <div class="section" style="margin-top:0" data-tour="risks">${section(1, "Data risk register", "", `${risks.length} risk types`)}
        ${table([
          { label: "Risk", html: (r) => `<b>${esc(SCENARIO[r.scenario_id] || r.title)}</b>` },
          { label: "Control", html: (r) => esc(CONTROL[r.scenario_id] || "–") },
          { label: "Pairs exposed", html: (r) => int(r.c.affected), num: true },
          { label: "Decisions changed", html: (r) => `<b>${int(r.c.flipped)}</b>`, num: true },
          { label: "Hit rate", html: (r) => (r.c.affected ? share(r.c.flipped / r.c.affected) : "–"), num: true },
          { label: "Materiality", html: (r) => { const [c, l] = materiality(r.c); return tag(c, l); } },
        ], risks, { rowAttr: (r) => `class="rowlink" data-go="#/stories/${r.scenario_id}" title="Open impact analysis"` })}
        <p class="table-note">Note: Exposed = formation or test window overlaps a logged issue on either leg. Changed = different gate reached, or backtest sign flips, with the control applied. Hit rate = changed / exposed. Select a row for the impact analysis.</p>
      </div>
      <div class="stack">
        ${p ? `<div class="section" style="margin-top:0" data-tour="pipeline-status">${section(2, "Pipeline status", "", `<a href="#/pipeline">Data quality</a>`)}
          ${table([
            { label: "Step", html: (s) => { const [n, name] = STEPS[s.id] || ["", s.id]; return `<span class="muted">${n}</span>&nbsp; ${esc(name)}`; } },
            { label: "Runs", html: (s) => int(s.runs), num: true },
            { label: "Status", html: (s) => { const [, c, w] = stepState(s); return tag(c, w); } },
          ], p.steps)}</div>` : ""}
        ${panel("Coverage", `<div class="panel-body"><dl class="kv" style="margin:0">
          <dt>Universe</dt><dd>${o.pairs} same-sector pairs</dd>
          <dt>Data versions</dt><dd>${o.variants}</dd>
          <dt>Price sources</dt><dd>${esc(sources.join(", ") || "–")}</dd>
          <dt>As of</dt><dd>${esc((state.meta.refreshed_at || "").slice(0, 16).replace("T", " "))} UTC</dd>
          <dt>Metadata</dt><dd>${state.meta.meta_live ? "Live (PostgreSQL)" : "Snapshot"}</dd>
        </dl></div>`)}
      </div>
    </div>
    ${foot()}`;
}

function foot() {
  const m = state.meta;
  return `<div class="foot">Source: PairLake warehouse summary tables, as of ${esc((m.refreshed_at || "").slice(0, 16).replace("T", " "))} UTC. Every figure is tagged with its data version and run id.${m.source === "demo" ? "<br>Demo environment: pair results are synthetic until the pairs jobs (#39–#43) deliver; pipeline and DQ code are production." : ""}</div>`;
}

// ------------------------------------------------------------------ page: impact analysis
async function pageStories(id) {
  const scs = state.meta.scenarios || [];

  if (!scs.length) {
    $app().innerHTML = `
      ${header({
        crumb: "Impact analysis",
        title: "Impact analysis",
        lead: "How data-quality controls affect research conclusions."
      })}
      ${panel(
        "No comparisons available",
        `<p>No impact scenarios are available for the current data versions.</p>
         <p>Historical pair analysis has been completed, but comparing
         how data-quality controls change research decisions requires
         additional data variants and scenario results.</p>`
      )}
      ${foot()}`;
    return;
  }

  if (!id || !scs.find((s) => s.scenario_id === id)) {
    location.replace(`#/stories/${scs[0].scenario_id}`);
    return;
  }
  const custom = state.custom && state.custom.id === id ? state.custom : null;
  const d = await api("story", { scenario: id, a: custom?.a, b: custom?.b });
  const s = d.scenario, A = d.stats.a, B = d.stats.b, a = d.a, b = d.b;
  const desc = Object.fromEntries(state.meta.variants.map((v) => [v.variant_id, v.description]));

  const parts = [`<b>${plural(d.n_flip, "pair")}</b> change${d.n_flip === 1 ? "s" : ""} trade decision between the two versions${d.touched ? ` (${d.touched} pairs exposed to a logged data issue)` : ""}.`];
  if (A.traded !== B.traded) parts.push(`Pairs reaching trading: <b>${A.traded} → ${B.traded}</b>.`);
  if (A.sharpe != null && B.sharpe != null) parts.push(Math.abs(B.sharpe - A.sharpe) < SAME
    ? `Average Sharpe of traded pairs is unchanged at <b>${fmt(B.sharpe)}</b>.`
    : `Average Sharpe of traded pairs ${B.sharpe < A.sharpe ? "falls" : "rises"} from <b>${fmt(A.sharpe)}</b> to <b>${fmt(B.sharpe)}</b>.`);
  const big = d.moved[0];
  if (big && Math.abs(big.d_sharpe) > 0.2) parts.push(`Largest silent change: <b class="mono">${esc(big.pair_id)}</b>, Sharpe ${fmt(big.sharpe_a)} → ${fmt(big.sharpe_b)}, return ${pct(big.total_return_a)} → ${pct(big.total_return_b)}.`);

  const causes = (r) => r.causes.length ? r.causes.map((c) => `<span class="cause">${esc(cname(c.check))} · <b class="mono">${esc(c.ticker)}</b> ${esc(c.date)}</span>`).join("") : `<span class="muted">no logged issue</span>`;
  const verdict = (stage, sh) => `${esc(STAGE[stage] || stage)}${sh != null ? ` <span class="muted mono">${fmt(sh)}</span>` : ""}`;

  $app().innerHTML = `
    ${header({
      crumb: "Impact analysis",
      title: esc(d.custom ? "Custom comparison" : s.title),
      lead: d.custom ? "Two data versions of your choice, same research code." : esc(s.story),
    })}
    <div class="tabs" data-tour="scenarios">${scs.map((x) => `<button class="tab ${x.scenario_id === id ? "on" : ""}" data-go="#/stories/${x.scenario_id}">${esc(SCENARIO[x.scenario_id] || x.scenario_id)}</button>`).join("")}</div>

    <div class="grid g-main">
      ${panel("Summary", `<div class="answer">${parts.join(" ")}</div>
        <div class="versus">
          <div class="side a"><div class="who">Before · issue left in</div><div class="name">${esc(vname(a))}</div><div class="desc">${esc(desc[a] || "")}</div></div>
          <div class="side b"><div class="who">After · control applied</div><div class="name">${esc(vname(b))}</div><div class="desc">${esc(desc[b] || "")}</div></div>
        </div>`, d.custom ? "" : `Control: ${esc(CONTROL[id] || "–")}`)}
      <div data-tour="metrics">${panel("Headline metrics", compareTable([
        ["Pairs traded", A.traded, B.traded, int],
        ["Avg Sharpe, traded", A.sharpe, B.sharpe, fmt, "Return per unit of risk; above 0 = profit"],
        ["Median return, traded", A.ret, B.ret, pct],
        ["Worst single day", A.worst, B.worst, pct, "Largest one-day loss of any pair"],
      ]))}</div>
    </div>

    <div class="section">${section(1, "Issues detected", "Data-quality checks that fired, and how the pipeline handled each one in the two versions.", `${d.issues.length} issues`)}
      ${table([
        { label: "Ticker", html: (r) => `<span class="tk">${esc(r.ticker)}</span>` },
        { label: "Check", html: (r) => esc(cname(r.check_name)) },
        { label: "Date", nowrap: true, html: (r) => `<span class="mono">${esc(r.date_from === r.date_to || !r.date_to ? r.date_from : `${r.date_from} → ${r.date_to}`)}</span>` },
        { label: "Before", html: (r) => actBadge(r.action) },
        { label: "After", html: (r) => r.after_action ? `${actBadge(r.after_action)}${r.after_check ? ` <span class="muted">(${esc(cname(r.after_check).toLowerCase())})</span>` : ""}` : tag("t-ok", "Resolved") },
        { label: "Pairs exposed", key: "pairs", num: true },
        { label: "Decisions changed", key: "flips", num: true },
      ], d.issues, { empty: "No data issue was logged for this comparison." })}
    </div>

    <div class="section" data-tour="funnel">${section(2, "Screening funnel", `All ${A.pairs === B.pairs ? A.pairs : `${A.pairs} / ${B.pairs}`} same-sector pairs through the correlation, cointegration and trading gates. A gap between the bars is screening driven by data, not by the market.`)}
      <div class="card chart-card"><div class="chart" id="funnel"></div></div>
    </div>

    <div class="section" data-tour="decisions">${section(3, "Decision changes", "Pairs that stop at a different gate or change backtest sign, with the data issue behind each change. Select a row to open the pair.")}
      <div class="subtabs"><button class="subtab on" data-sub="flips">Decision changed (${d.flips.length})</button><button class="subtab" data-sub="moved">Same decision, different P&amp;L (${d.moved.length})</button></div>
      <div id="sub-flips">${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Before", html: (r) => verdict(r.stage_a, r.sharpe_a) },
        { label: "After", html: (r) => verdict(r.stage_b, r.sharpe_b) },
        { label: "Root cause", html: causes },
      ], d.flips, { empty: "No pair changes decision between these two versions.", rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}</div>
      <div id="sub-moved" hidden>${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Sharpe before", html: (r) => fmt(r.sharpe_a), num: true },
        { label: "Sharpe after", html: (r) => `<b>${fmt(r.sharpe_b)}</b>`, num: true },
        { label: "Δ Sharpe", html: (r) => `<span class="${tone(r.sharpe_b - r.sharpe_a)}">${signed(r.sharpe_b - r.sharpe_a)}</span>`, num: true },
        { label: "Return before", html: (r) => pct(r.total_return_a), num: true },
        { label: "Return after", html: (r) => `<b>${pct(r.total_return_b)}</b>`, num: true },
        { label: "Root cause", html: causes },
      ], d.moved, { empty: "None.", rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}</div>
    </div>

    <div class="section">${section(4, "Signal comparison", "Spread z-score of one affected pair in both versions. Divergence usually starts at a data-issue marker.")}
      ${d.closeup.length ? `<div class="controls">
          <label class="field">Pair<select id="cu-pair">${d.closeup.map((p) => `<option>${esc(p)}</option>`).join("")}</select></label>
          <button class="btn" id="cu-open">Open in pair explorer →</button></div><div id="cu"></div>`
        : `<div class="empty">None of the changed pairs was traded in either version, so there is no signal to compare.</div>`}
    </div>

    <div class="section" data-tour="custom">
      <details ${d.custom ? "open" : ""}><summary>Compare any two data versions</summary>
        <div class="controls" style="padding-bottom:12px">
          <label class="field">Before<select id="cx-a">${state.meta.variants.map((v) => `<option value="${v.variant_id}" ${v.variant_id === a ? "selected" : ""}>${esc(vname(v.variant_id))}</option>`).join("")}</select></label>
          <label class="field">After<select id="cx-b">${state.meta.variants.map((v) => `<option value="${v.variant_id}" ${v.variant_id === b ? "selected" : ""}>${esc(vname(v.variant_id))}</option>`).join("")}</select></label>
          <button class="btn primary" id="cx-go">Compare</button>${d.custom ? `<button class="btn" id="cx-reset">Back to preset</button>` : ""}
        </div></details>
    </div>
    ${foot()}`;

  draw(document.getElementById("funnel"), funnelSpec(d.funnel, a, b));
  document.querySelectorAll("[data-sub]").forEach((t) => t.addEventListener("click", () => {
    document.querySelectorAll("[data-sub]").forEach((x) => x.classList.toggle("on", x === t));
    document.getElementById("sub-flips").hidden = t.dataset.sub !== "flips";
    document.getElementById("sub-moved").hidden = t.dataset.sub !== "moved";
  }));
  const sel = document.getElementById("cu-pair");
  if (sel) {
    const show = () => closeup(document.getElementById("cu"), sel.value, a, b);
    sel.addEventListener("change", show);
    document.getElementById("cu-open").addEventListener("click", () => { location.hash = `#/pair/${encodeURIComponent(sel.value)}`; });
    show();
  }
  document.getElementById("cx-go").addEventListener("click", () => {
    const ca = document.getElementById("cx-a").value, cb = document.getElementById("cx-b").value;
    if (ca === cb) { alert("Pick two different versions."); return; }
    state.custom = { id, a: ca, b: cb }; route();
  });
  document.getElementById("cx-reset")?.addEventListener("click", () => { state.custom = null; route(); });
}

// ------------------------------------------------------------------ page: data quality operations
async function pagePipeline() {
  const f = state.pipe || (state.pipe = { variant: "", run_day: "", latest: true });
  const d = await api("pipeline", { variant: f.variant, run_day: f.run_day, latest: f.latest });
  if (!d.kpis) { $app().innerHTML = header({ crumb: "Operations", title: "Data quality operations", lead: "No pipeline runs logged yet." }); return; }
  const k = d.kpis;
  const listIssues = d.issues.filter((r) => (!f.sev || r.severity === f.sev) && (!f.flipOnly || r.verdict_changes > 0));
  const shownIssues = f.all ? listIssues : listIssues.slice(0, 15);
  const sevLine = SEVS.filter((s) => k.by_severity[s]).map((s) => `${k.by_severity[s]} ${s}`).join(" · ");
  const runTag = (st) => st === "success" ? tag("t-ok", "Success") : st === "blocked" ? tag("t-block", "Blocked") : st === "failed" ? tag("t-failed", "Failed") : tag("", esc(st));

  $app().innerHTML = `
    ${header({
      crumb: "Operations",
      title: "Data quality operations",
      lead: "Every pipeline run and every failed data-quality check: where it was caught, how it was handled, and which research results it touched.",
    })}
    <div class="toolbar" data-tour="filters">
      <label class="field">Data version<select id="f-var"><option value="">All versions</option>${d.filters.variants.map((v) => `<option value="${v}" ${v === f.variant ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
      <label class="field">Run day<select id="f-day"><option value="">All days</option>${d.filters.days.map((x) => `<option ${x === f.run_day ? "selected" : ""}>${x}</option>`).join("")}</select></label>
      <label class="toggle"><input type="checkbox" id="f-latest" ${f.latest ? "checked" : ""}> Latest run per task only ${infoTip("Hides retries and older daily runs, so each problem shows up once")}</label>
      <span class="muted" style="margin-left:auto;padding-bottom:6px;font-size:11.5px">Metadata ${d.live ? "PostgreSQL, live" : "snapshot"}</span>
    </div>
    ${kpis([
      stat("Task runs", int(k.runs)),
      stat("Failed / blocked", k.bad ? `<span class="dn">${k.bad}</span>` : "0", k.latest_problem ? `latest: <code>${esc(k.latest_problem.task_id)}</code>` : "none",
        "Failed = the task crashed. Blocked = a critical check stopped the load on purpose."),
      stat("Open data issues", int(k.issues), sevLine),
      stat("Rows quarantined", int(k.quarantined), "held back from research"),
    ])}
    ${k.latest_problem ? `<p class="table-note">Latest problem run: ${runTag(k.latest_problem.status)} <code>${esc(k.latest_problem.task_id)}</code> ${esc(k.latest_problem.error || "no message")}</p>` : ""}

    <div class="section" data-tour="pipeline-map">${section(1, "Pipeline map", "Daily pipeline, steps 1–8: run count and the data issues each step caught.")}
      <div class="steps">${d.steps.map((s) => {
        const [color, , word] = stepState(s); const [n, name] = STEPS[s.id] || ["", s.id];
        const bs = [s.bad ? tag("t-block", `${s.bad} failed/blocked`) : "",
          ...SEVS.map((v) => (s[v] ? tag(`sev ${v}`, `${s[v]} ${v}`) : ""))].join("");
        return `<div class="step" style="--state:${color}"><div class="k">STEP ${n}</div><div class="t">${esc(name)}</div><div class="m">${plural(s.runs, "run")} · ${word}</div>${bs ? `<div class="bs">${bs}</div>` : ""}</div>`;
      }).join("")}</div>
      <div class="legend"><span><i style="background:var(--critical)"></i>attention</span><span><i style="background:var(--serious)"></i>major issues</span><span><i style="background:var(--warning)"></i>minor issues</span><span><i style="background:var(--good)"></i>healthy</span></div>
    </div>

    <div class="section" data-tour="issue-log">${section(2, "Issue log", "One row per failed check on one ticker and date range, most severe first. Select a row for detail and affected pairs.", `${listIssues.length} shown of ${d.issues.length}`)}
      <div class="controls" style="align-items:center">
        <div class="chips">${[["", `All ${d.issues.length}`], ...SEVS.map((s) => [s, `${s[0].toUpperCase() + s.slice(1)} ${d.issues.filter((r) => r.severity === s).length}`])]
          .map(([s, l]) => `<button class="tab ${f.sev === s || (!f.sev && !s) ? "on" : ""}" data-sev="${s}">${l}</button>`).join("")}</div>
        <label class="toggle" style="padding:0"><input type="checkbox" id="f-flip" ${f.flipOnly ? "checked" : ""}> Only issues that changed a decision</label>
      </div>
      ${table([
        { label: "Severity", html: (r) => sevBadge(r.severity) },
        { label: "Check", html: (r) => esc(cname(r.check_name)) },
        { label: "Ticker", html: (r) => r.ticker ? `<span class="tk">${esc(r.ticker)}</span>` : `<span class="muted">whole dataset</span>` },
        { label: "Date", nowrap: true, html: (r) => `<span class="mono">${esc(r.date_from || "–")}</span>` },
        { label: "Handling", html: (r) => actBadge(r.action) },
        { label: "Data version", html: (r) => r.variant_id ? esc(vname(r.variant_id)) : `<span class="muted">all (raw)</span>` },
        { label: "Pairs exposed", key: "affected_pairs", num: true },
        { label: "Decisions changed", key: "verdict_changes", num: true },
      ], shownIssues, { empty: "No failed checks match.", rowAttr: (r) => `class="rowlink" data-issue="${r.issue_id}"` })}
      ${listIssues.length > shownIssues.length ? `<div style="text-align:center;padding:10px;border-top:1px solid var(--border)"><button class="btn" id="show-all">Show all ${listIssues.length} issues</button></div>` : ""}
      <div id="issue-detail"></div>
    </div>

    <div class="section" data-tour="trends">${section(3, "Trends & run history", "")}
      <div class="subtabs"><button class="subtab on" data-sub="pass">Check pass rate by layer</button><button class="subtab" data-sub="runs">Run history</button></div>
      <div id="sub-pass"><div class="card chart-card"><div class="chart" id="pass"></div><p class="chart-note">Share of data-quality checks passed, per layer and day.</p></div></div>
      <div id="sub-runs" hidden>${table([
        { label: "Status", html: (r) => runTag(r.status) },
        { label: "Task", html: (r) => `<code>${esc(r.task_id)}</code>` },
        { label: "Data version", html: (r) => r.variant_id ? esc(vname(r.variant_id)) : `<span class="muted">–</span>` },
        { label: "Started (UTC)", html: (r) => `<span class="mono">${esc((r.started_at || "").slice(0, 16).replace("T", " "))}</span>` },
        { label: "Duration s", html: (r) => fmt(r.duration_s, 0), num: true },
        { label: "Rows in", html: (r) => int(r.rows_in), num: true },
        { label: "Rows out", html: (r) => int(r.rows_out), num: true },
        { label: "Quarantined", html: (r) => int(r.rows_quarantined), num: true },
        { label: "Error", html: (r) => r.error ? `<span class="dn">${esc(r.error)}</span>` : "" },
      ], d.runs)}</div>
    </div>
    ${foot()}`;

  const refilter = () => { f.variant = document.getElementById("f-var").value; f.run_day = document.getElementById("f-day").value; f.latest = document.getElementById("f-latest").checked; route(); };
  ["f-var", "f-day", "f-latest"].forEach((x) => document.getElementById(x).addEventListener("change", refilter));
  document.querySelectorAll("[data-sev]").forEach((b) => b.addEventListener("click", () => { f.sev = b.dataset.sev; f.all = false; route(); }));
  document.getElementById("f-flip").addEventListener("change", (e) => { f.flipOnly = e.target.checked; route(); });
  document.getElementById("show-all")?.addEventListener("click", () => { f.all = true; route(); });
  document.querySelectorAll("[data-sub]").forEach((t) => t.addEventListener("click", () => {
    document.querySelectorAll("[data-sub]").forEach((x) => x.classList.toggle("on", x === t));
    document.getElementById("sub-pass").hidden = t.dataset.sub !== "pass";
    document.getElementById("sub-runs").hidden = t.dataset.sub !== "runs";
  }));
  document.querySelectorAll("[data-issue]").forEach((tr) => tr.addEventListener("click", () => {
    document.querySelectorAll("[data-issue]").forEach((x) => x.classList.toggle("selected", x === tr));
    issueDetail(Number(tr.dataset.issue));
  }));

  const layers = Object.keys(LAYER_COLORS).filter((l) => d.passrate.some((r) => r.layer === l));
  draw(document.getElementById("pass"), {
    data: { values: d.passrate }, height: 220,
    encoding: { x: { field: "day", type: "temporal", title: null, axis: { format: "%b %d", tickCount: "day" } },
      y: { field: "rate", type: "quantitative", title: "Checks passed", axis: { format: "%" }, scale: { domain: [0, 1] } },
      color: { field: "layer", type: "nominal", title: null, scale: { domain: layers, range: layers.map((l) => LAYER_COLORS[l]) } },
      tooltip: [{ field: "day", type: "temporal", format: "%Y-%m-%d", title: "Day" }, { field: "layer", title: "Layer" },
        { field: "rate", format: ".0%", title: "Passed" }, { field: "checks", title: "Checks" }] },
    mark: { type: "line", strokeWidth: 1.5, point: { size: 30, filled: true } },
  });
}

async function issueDetail(id) {
  const box = document.getElementById("issue-detail");
  box.innerHTML = `<div class="card detail"><div class="loading" style="padding:10px">Loading…</div></div>`;
  const d = await api("issue", { id });
  const x = d.issue;
  const when = x.date_from && x.date_from !== x.date_to ? `${x.date_from} → ${x.date_to}` : x.date_from || "–";
  box.innerHTML = `<div class="card detail">
    <h3>${sevBadge(x.severity)} ${esc(cname(x.check_name))} · ${x.ticker ? `<span class="tk">${esc(x.ticker)}</span>` : "whole dataset"}</h3>
    <dl class="kv">
      <dt>Window</dt><dd class="mono">${esc(when)}</dd>
      <dt>Caught by</dt><dd>step <code>${esc(x.task_id)}</code> on <code>${esc(x.dataset_id)}</code>, ${int(x.rows_failed)} rows</dd>
      <dt>Handling</dt><dd>${actBadge(x.action)} ${esc(ACTION_MEANS[x.action] || "")}</dd>
      ${x.variant_id ? `<dt>Data version</dt><dd>${esc(vname(x.variant_id))}</dd>` : ""}
      ${x.quarantine_path ? `<dt>Quarantined rows</dt><dd><code>${esc(x.quarantine_path)}</code></dd>` : ""}
    </dl>
    ${d.impact.length ? `<div style="font-weight:650;margin:4px 0 8px">Pairs exposed: ${new Set(d.impact.map((r) => r.pair_id)).size} · decisions changed: ${new Set(d.impact.filter((r) => r.verdict_changed).map((r) => r.pair_id)).size}</div>
      ${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Compared with", html: (r) => esc(vname(r.baseline_variant_id)) },
        { label: "Hit during", html: (r) => esc(r.stage_affected === "screening" ? "screening (formation window)" : "trading (test window)") },
        { label: "With issue", html: (r) => `${esc(STAGE[r.stage_before] || r.stage_before)} <span class="muted mono">${fmt(r.sharpe_before)}</span>` },
        { label: "Issue handled", html: (r) => `${esc(STAGE[r.stage_after] || r.stage_after)} <span class="muted mono">${fmt(r.sharpe_after)}</span>` },
        { label: "Decision", html: (r) => r.verdict_changed ? tag("major", "Changed") : `<span class="muted">same</span>` },
      ], d.impact, { rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}`
      : `<p class="muted" style="font-size:12.5px;margin:0">No pair impact recorded: no pair's window overlaps this issue, or the impact job has not run yet.${d.pairs.length ? ` Pairs with this ticker: ${d.pairs.slice(0, 12).map((p) => `<a class="mono" href="#/pair/${encodeURIComponent(p)}">${esc(p)}</a>`).join(", ")}` : ""}</p>`}
    ${x.detail ? `<details><summary>Technical detail</summary><pre class="json">${esc(JSON.stringify(x.detail, null, 2))}</pre></details>` : ""}
  </div>`;
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

// ------------------------------------------------------------------ page: pair explorer
async function pagePair(id) {
  const list = state.pairs || (state.pairs = await api("pairs"));
  if (!id) { location.replace(`#/pair/${encodeURIComponent(list.suggest[0] || list.pairs[0])}`); return; }
  const d = await api("pair", { id });
  const traded = d.verdicts.filter((v) => v.stage === "traded");
  const missing = d.verdicts.filter((v) => v.stage === "not_in_universe");
  const stopped = d.verdicts.filter((v) => v.stage !== "traded" && v.stage !== "not_in_universe");
  const parts = [`<b class="mono">${esc(d.pair)}</b> (${esc(d.sector)}) is traded in <b>${traded.length} of ${d.verdicts.length}</b> data versions.`];
  stopped.slice(0, 2).forEach((v) => parts.push(`In <i>${esc(vname(v.variant))}</i> it stops at “${esc(STAGE[v.stage])}”${v.reason ? `: ${esc(reason(v.reason))}` : ""}.`));
  if (missing.length) parts.push(`It is absent from <i>${esc(missing.map((v) => vname(v.variant)).join(", "))}</i>, where a leg is outside the universe.`);
  const sh = d.verdicts.filter((v) => v.sharpe != null);
  if (sh.length > 1) {
    const lo = sh.reduce((m, v) => (v.sharpe < m.sharpe ? v : m)), hi = sh.reduce((m, v) => (v.sharpe > m.sharpe ? v : m));
    if (hi.sharpe - lo.sharpe > 0.2) parts.push(`Sharpe ranges from <b>${fmt(lo.sharpe)}</b> (${esc(vname(lo.variant))}) to <b>${fmt(hi.sharpe)}</b> (${esc(vname(hi.variant))}).`);
  }
  const nIss = new Set(d.issues.map((i) => `${i.ticker}${i.check}${i.date}`)).size;
  parts.push(nIss ? `${plural(nIss, "data issue")} touched its legs.` : "No data issue touched its legs.");
  const [ta, tb] = d.pair.split(":");

  $app().innerHTML = `
    ${header({
      crumb: "Research",
      title: "Pair explorer",
      lead: "One pair across every data version: where it was accepted or rejected, why, and which data issues touched it.",
    })}
    <div class="toolbar" data-tour="pair-search">
      <label class="field">Pair<input type="search" id="pair-in" list="pair-list" value="${esc(d.pair)}" placeholder="e.g. AMD:AVGO" autocomplete="off"></label>
      <datalist id="pair-list">${list.pairs.map((p) => `<option value="${esc(p)}">`).join("")}</datalist>
      <div class="field" style="flex:1">Data-dependent pairs<div class="chips">${list.suggest.slice(0, 10).map((p) => `<button class="chip" data-go="#/pair/${encodeURIComponent(p)}">${esc(p)}</button>`).join("")}</div></div>
    </div>
    <div data-tour="pair-summary">${panel("Summary", `<div class="answer">${parts.join(" ")}</div>`, `${esc(d.sector)}`)}</div>

    <div class="section" data-tour="pair-verdicts">${section(1, "Decision by data version", `Gates: same sector → correlated (${d.corr_threshold != null ? `≥ ${fmt(d.corr_threshold)}` : "threshold"}) → cointegrated (${d.coint_threshold != null ? `p < ${fmt(d.coint_threshold)}` : "threshold"}) → traded. Rows that differ mean the conclusion depends on data handling.`)}
      ${table([
        { label: "Data version", html: (r) => `<b>${esc(vname(r.variant))}</b>` },
        { label: "Gates", html: (r) => `<span class="gates">${[1, 2, 3, 4].map((g) => `<span class="${g <= r.rank ? "on" : "off"}">■</span>`).join("")}</span>` },
        { label: "Reached", html: (r) => r.stage === "traded" ? tag("t-ok", "Traded") : r.stage === "not_in_universe" ? tag("", "Not in universe") : esc(STAGE[r.stage] || r.stage) },
        { label: "Reason", html: (r) => r.stage === "not_in_universe" ? `<span class="muted">a leg is excluded in this version</span>` : esc(reason(r.reason)) },
        { label: "Corr", html: (r) => fmt(r.corr), num: true },
        { label: "Coint p", html: (r) => fmt(r.p, 3), num: true },
        { label: "Sharpe", html: (r) => `<span class="${tone(r.sharpe)}">${fmt(r.sharpe)}</span>`, num: true },
        { label: "Return", html: (r) => `<span class="${tone(r.ret)}">${pct(r.ret)}</span>`, num: true },
        { label: "Trades", html: (r) => int(r.trades), num: true },
        { label: "Worst day", html: (r) => pct(r.worst), num: true },
      ], d.verdicts)}
    </div>

    <div class="section" data-tour="pair-issues">${section(2, `Data issues on ${esc(ta)} and ${esc(tb)}`, "", `${d.issues.length} issues`)}
      ${table([
        { label: "Date", nowrap: true, html: (r) => `<span class="mono">${esc(r.date)}</span>` },
        { label: "Ticker", html: (r) => `<span class="tk">${esc(r.ticker)}</span>` },
        { label: "Check", nowrap: true, html: (r) => esc(cname(r.check)) },
        { label: "Severity", html: (r) => sevBadge(r.severity) },
        { label: "Handling", html: (r) => actBadge(r.action) },
        { label: "In data versions", html: (r) => r.variants.length ? r.variants.map((v) => esc(vname(v))).join(", ") : `<span class="muted">all (raw)</span>` },
      ], d.issues, { empty: "No data issue touched these tickers." })}
    </div>

    <div class="section" data-tour="pair-signal">${section(3, "Signal comparison", "Spread z-score in two versions; pre-selected are the two whose results differ most.")}
      ${d.signal_variants.length ? `<div class="controls">
          <label class="field"><span class="vchip">Series A</span><select id="z-a">${d.signal_variants.map((v) => `<option value="${v}" ${v === d.default_a ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
          <label class="field"><span class="vchip b">Series B</span><select id="z-b">${d.signal_variants.map((v) => `<option value="${v}" ${v === d.default_b ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
        </div><div id="zbox"></div>`
        : `<div class="empty">No trading signal: the pair never passed the cointegration gate in any version.</div>`}
    </div>
    ${foot()}`;

  const inp = document.getElementById("pair-in");
  inp.addEventListener("change", () => {
    const v = inp.value.trim().toUpperCase();
    if (list.pairs.includes(v)) location.hash = `#/pair/${encodeURIComponent(v)}`;
    else inp.setCustomValidity("Unknown pair"), inp.reportValidity();
  });
  const za = document.getElementById("z-a");
  if (za) {
    const zb = document.getElementById("z-b");
    const show = () => closeup(document.getElementById("zbox"), d.pair, za.value, zb.value);
    za.addEventListener("change", show); zb.addEventListener("change", show); show();
  }
}

// ------------------------------------------------------------------ guided tour (first visit per page; "Guide" replays)
// Each step points at an element; steps whose element is not on the page are skipped.
const TOURS = {
  home: [
    { el: "#nav", title: "Four pages", text: "<b>Overview</b> is the summary. <b>Impact analysis</b> compares two versions of the data. <b>Data quality</b> lists every pipeline run and failed check. <b>Pair explorer</b> follows one pair across every version." },
    { el: "[data-tour=takeaways]", title: "Key takeaways", text: "The bottom line: how much the research results change once the data problems are handled." },
    { el: "[data-tour=kpis]", title: "Headline numbers", text: "<b>Uncontrolled</b> is the raw vendor feed with no fixes; <b>controlled</b> has every data control applied. <b>Decisions at risk</b> counts pairs whose trade decision depends on data handling. Hover a <b>*</b> for its definition." },
    { el: "[data-tour=risks]", title: "Data risk register", text: "One row per kind of data problem: stock splits, missing days, ticker changes, delisted stocks, disagreeing sources. <b>Click a row</b> to see exactly which pairs it changed." },
    { el: "[data-tour=pipeline-status]", title: "Pipeline status", text: "The eight pipeline steps and whether each one is healthy. The Data quality page has the full log." },
    { el: "#statusbar", title: "Which data you are looking at",
      text: () => (state.meta?.source === "demo"
        ? "Environment says <b>Demo</b>: pair results are synthetic until the pairs jobs are finished. The pipeline and data-quality code are real. <b>As of</b> shows when the numbers were last refreshed."
        : "Environment says <b>Warehouse</b>: real data from the pipeline. <b>As of</b> shows when the numbers were last refreshed.") },
    { el: "#glossary-btn", title: "Glossary", text: "Not sure what a gate, a data version or a z-score is? Open the glossary any time." },
    { el: "#tour-btn", title: "Replay the tour", text: "Every page has its own short tour. Click <b>Guide</b> to replay the one for the page you are on." },
  ],
  stories: [
    { el: "[data-tour=scenarios]", title: "Pick a data problem", text: "Each tab is one kind of data problem. <b>All controls combined</b> turns every fix on at once." },
    { el: ".versus", title: "Before vs. after", text: "Same research code, two versions of the data. <b>Before</b> keeps the problem in; <b>after</b> applies the control. Everything below compares these two." },
    { el: "[data-tour=metrics]", title: "What changed", text: "Pairs traded, Sharpe, returns and the worst single day, before and after." },
    { el: "[data-tour=funnel]", title: "Screening funnel", text: "How many pairs pass each gate in each version. A gap between the two bars is caused by the data, not by the market." },
    { el: "[data-tour=decisions]", title: "Which pairs flipped, and why", text: "Every pair whose decision changed, with the data issue behind it. <b>Click a row</b> to open that pair." },
    { el: "[data-tour=custom]", title: "Compare any two versions", text: "Open this to compare any two data versions you choose." },
  ],
  pipeline: [
    { el: "[data-tour=filters]", title: "Filters", text: "Narrow everything to one data version or one run day. <b>Latest run per task only</b> hides retries, so each problem shows up once." },
    { el: "[data-tour=pipeline-map]", title: "Pipeline map", text: "Steps 1&ndash;8 of the daily pipeline. The colored bar shows each step's health; the tags count the issues it caught." },
    { el: "[data-tour=issue-log]", title: "Issue log", text: "One row per failed check, most severe first. <b>Handling</b> says what the pipeline did: Blocked, Quarantined, Fixed or Warned only. <b>Click a row</b> to see which pairs it touched." },
    { el: "[data-tour=trends]", title: "Trends and run history", text: "The share of checks passed per layer over time, and every task run with its row counts." },
  ],
  pair: [
    { el: "[data-tour=pair-search]", title: "Choose a pair", text: "Type a pair such as <b>AMD:AVGO</b>, or click one of the suggested pairs whose result depends on the data." },
    { el: "[data-tour=pair-summary]", title: "The short answer", text: "In how many data versions the pair is traded, and why it stops in the others." },
    { el: "[data-tour=pair-verdicts]", title: "Decision by data version", text: "One row per data version: how far the pair got through the four gates, and why it stopped. Rows that differ mean the conclusion depends on data handling." },
    { el: "[data-tour=pair-issues]", title: "Data issues on its two stocks", text: "Every data-quality issue on either stock, and how the pipeline handled it." },
    { el: "[data-tour=pair-signal]", title: "Signal comparison", text: "The pair's z-score in two versions. Red dashed lines mark data issues; the two lines usually part ways at one of them." },
  ],
};

const tour = { key: null, steps: [], i: 0, dom: null, raf: 0 };

function tourDom() {
  if (tour.dom) return tour.dom;
  const wrap = document.createElement("div");
  wrap.className = "tour";
  wrap.hidden = true;
  wrap.innerHTML = `<div class="tour-block"></div><div class="tour-hole"></div>
    <div class="tour-pop" role="dialog" aria-modal="true" aria-labelledby="tour-title">
      <div class="tour-arrow"></div>
      <div class="tour-count" id="tour-count"></div>
      <h3 id="tour-title"></h3><p id="tour-text"></p>
      <div class="tour-btns"><button class="tour-skip" id="tour-skip">Skip tour</button>
        <span style="flex:1"></span><button class="btn" id="tour-back">Back</button><button class="btn primary" id="tour-next">Next</button></div>
    </div>`;
  document.body.appendChild(wrap);
  wrap.querySelector("#tour-skip").addEventListener("click", () => endTour());
  wrap.querySelector("#tour-back").addEventListener("click", () => showStep(tour.i - 1));
  wrap.querySelector("#tour-next").addEventListener("click", () => (tour.i + 1 < tour.steps.length ? showStep(tour.i + 1) : endTour()));
  tour.dom = wrap;
  return wrap;
}

function startTour(key, force = false) {
  if (!force && localGet(`tour.${key}`)) return;
  const steps = (TOURS[key] || []).filter((s) => document.querySelector(s.el));
  if (!steps.length) return;
  Object.assign(tour, { key, steps });
  tourDom().hidden = false;
  document.body.classList.add("touring");
  showStep(0);
}

function endTour(markSeen = true) {
  if (!tour.key) return;
  if (markSeen) localSet(`tour.${tour.key}`, "1");
  tour.key = null;
  tour.dom.hidden = true;
  document.body.classList.remove("touring");
}

function showStep(i) {
  if (i < 0 || i >= tour.steps.length) return;
  tour.i = i;
  const s = tour.steps[i], d = tour.dom;
  d.querySelector("#tour-count").textContent = `${i + 1} / ${tour.steps.length}`;
  d.querySelector("#tour-title").textContent = s.title;
  d.querySelector("#tour-text").innerHTML = typeof s.text === "function" ? s.text() : s.text;
  d.querySelector("#tour-back").hidden = i === 0;
  d.querySelector("#tour-next").textContent = i === tour.steps.length - 1 ? "Done" : "Next";
  // bring the target into view below the sticky masthead
  const el = document.querySelector(s.el);
  if (el && !el.closest(".masthead")) {
    const mh = document.querySelector(".masthead").offsetHeight, r = el.getBoundingClientRect();
    if (r.top < mh + 12 || r.bottom > innerHeight - 12) {
      const fits = r.height + mh + 220 < innerHeight;
      window.scrollTo({ top: window.scrollY + r.top - (fits ? mh + 24 : mh + 16), behavior: "instant" });
    }
  }
  placeTour();
  d.querySelector("#tour-next").focus({ preventScroll: true });
}

// position the highlight on the target and the popover next to it, arrow pointing at it
function placeTour() {
  if (!tour.key) return;
  const el = document.querySelector(tour.steps[tour.i].el);
  const d = tour.dom, hole = d.querySelector(".tour-hole"), pop = d.querySelector(".tour-pop"), arrow = d.querySelector(".tour-arrow");
  if (!el) { endTour(false); return; }
  const pad = 6, gap = 14, m = 12;
  const r = el.getBoundingClientRect();
  const t = { top: r.top - pad, left: r.left - pad, width: r.width + 2 * pad, height: r.height + 2 * pad };
  Object.assign(hole.style, { top: `${t.top}px`, left: `${t.left}px`, width: `${t.width}px`, height: `${t.height}px` });
  // dark layer over the whole page with the target cut out (even-odd fill leaves the inner rectangle clear)
  const L = t.left, T = t.top, R = t.left + t.width, B = t.top + t.height;
  d.querySelector(".tour-block").style.clipPath =
    `polygon(evenodd, 0 0, 100% 0, 100% 100%, 0 100%, 0 0, ${L}px ${T}px, ${R}px ${T}px, ${R}px ${B}px, ${L}px ${B}px, ${L}px ${T}px)`;

  const pw = pop.offsetWidth, ph = pop.offsetHeight, vw = innerWidth, vh = innerHeight;
  const clampX = (x) => Math.max(m, Math.min(x, vw - pw - m));
  const clampY = (y) => Math.max(m, Math.min(y, vh - ph - m));
  let side, x, y;
  if (t.top + t.height + gap + ph <= vh - m) { side = "bottom"; y = t.top + t.height + gap; x = clampX(r.left + r.width / 2 - pw / 2); }
  else if (t.top - gap - ph >= m) { side = "top"; y = t.top - gap - ph; x = clampX(r.left + r.width / 2 - pw / 2); }
  else if (t.left + t.width + gap + pw <= vw - m) { side = "right"; x = t.left + t.width + gap; y = clampY(r.top + Math.min(r.height, vh) / 2 - ph / 2); }
  else if (t.left - gap - pw >= m) { side = "left"; x = t.left - gap - pw; y = clampY(r.top + Math.min(r.height, vh) / 2 - ph / 2); }
  else { side = "none"; x = clampX(vw / 2 - pw / 2); y = vh - ph - m; } // target fills the screen: float at the bottom
  Object.assign(pop.style, { left: `${x}px`, top: `${y}px` });
  pop.dataset.side = side;

  // the arrow points at the middle of the visible part of the target
  const visTop = Math.max(r.top, 0), visBot = Math.min(r.bottom, vh);
  if (side === "top" || side === "bottom") arrow.style.cssText = `left:${Math.max(16, Math.min(r.left + r.width / 2 - x, pw - 16))}px`;
  else if (side === "left" || side === "right") arrow.style.cssText = `top:${Math.max(16, Math.min((visTop + visBot) / 2 - y, ph - 16))}px`;
}

const replaceTour = () => { cancelAnimationFrame(tour.raf); tour.raf = requestAnimationFrame(placeTour); };
window.addEventListener("resize", replaceTour);
window.addEventListener("scroll", replaceTour, { passive: true });
document.addEventListener("keydown", (e) => {
  if (!tour.key) return;
  if (e.key === "Escape") endTour();
  else if (e.key === "ArrowRight") showStep(tour.i + 1);
  else if (e.key === "ArrowLeft") showStep(tour.i - 1);
});

// ------------------------------------------------------------------ page: no data yet (setup checklist)
async function pageNoData() {
  let st = null;
  try { st = await (await fetch("/api/status")).json(); } catch { /* old server: show the plain message */ }
  const w = st?.warehouse || {};
  const priceRows = (w.prices || []).reduce((n, r) => n + r.rows, 0);
  const steps = [
    ["Price data in the warehouse", priceRows > 0,
      priceRows > 0 ? `${int(priceRows)} rows in <code>fact_daily_price</code> across ${w.prices.length} data versions`
        : w.exists ? "the warehouse has no prices yet" : "no warehouse file yet",
      "<code>make snapshot-restore FILE=…</code> (team snapshot), or the backfill + staging jobs (docs/dataset_sizes.md)"],
    ["Pair results", (w.pair_rows || 0) > 0,
      (w.pair_rows || 0) > 0 ? `${int(w.pair_rows)} rows in <code>fact_pair_funnel</code>` : "no pair results loaded",
      "the pair pipeline (<code>pairlake_variants</code>), then <code>make curated VARIANT=…</code> per variant"],
    ["Dashboard summaries", (w.summary_rows || 0) > 0,
      (w.summary_rows || 0) > 0 ? `${int(w.summary_rows)} rows` : "not built",
      "<code>make impact</code>, then <code>make summaries</code>"],
  ];
  const next = steps.find((x) => !x[1]);
  $app().innerHTML = `
    ${header({ crumb: "Setup", title: "No data yet",
      lead: next ? `Nothing to show until the pipeline has produced pair results. Next step: <b>${next[0].toLowerCase()}</b>.` : "The warehouse is complete; reload the page." })}
    ${w.error ? `<p class="table-note dn">Could not read the warehouse: ${esc(w.error)}</p>` : ""}
    <div class="section" style="margin-top:0">${section(1, "Pipeline status on this machine", "")}
      ${table([
        { label: "Step", html: (r) => `<b>${r[0]}</b>` },
        { label: "Status", html: (r) => (r[1] ? tag("t-ok", "Done") : r === next ? tag("minor", "Next") : tag("", "Waiting")) },
        { label: "Found", html: (r) => r[2] },
        { label: "How to produce it", html: (r) => (r[1] ? `<span class="muted">–</span>` : r[3]) },
      ], steps)}
      ${(w.prices || []).length ? `<p class="table-note">Prices per data version: ${w.prices.map((r) => `${esc(r.variant)} ${int(r.rows)}`).join(" · ")}</p>` : ""}
    </div>
    <p class="table-note" style="margin-top:18px">${st?.demo ? "A demo file exists but has no summaries; rerun" : "To preview the pages with synthetic results, run"} <code>make demo-data</code>.</p>`;
}

// ------------------------------------------------------------------ router + chrome
async function route() {
  const [, page = "", ...rest] = location.hash.replace(/^#/, "").split("/");
  const arg = rest.length ? decodeURIComponent(rest.join("/")) : null;
  const key = { "": "home", stories: "stories", pipeline: "pipeline", pair: "pair" }[page] || "home";
  document.querySelectorAll("#nav a").forEach((a) => a.classList.toggle("active", a.dataset.route === key));
  endTour(false);
  state.page = null;
  try {
    if (!state.meta) await loadMeta();
    if (!state.meta.source) {
      await pageNoData();
      return;
    }
    const scrollTop = window.scrollY;
    if (key === "home") await pageHome();
    else if (key === "stories") await pageStories(arg);
    else if (key === "pipeline") await pagePipeline();
    else await pagePair(arg);
    if (state.lastKey === `${key}/${arg}`) window.scrollTo(0, scrollTop); else window.scrollTo(0, 0);
    state.lastKey = `${key}/${arg}`;
    if (document.querySelector("[data-tour]")) {   // the page rendered (not a redirect)
      state.page = key;
      setTimeout(() => { if (state.page === key && !tour.key) startTour(key); }, 400);
    }
  } catch (e) {
    $app().innerHTML = /not screened in this formation window/.test(e.message)
      ? `<div class="notice"><b>Not in this window.</b> ${esc(arg)} was not screened in the selected formation window (one of its stocks had no prices then). Pick another window in the status bar.</div>`
      : `<div class="error"><b>Something went wrong.</b> ${esc(e.message)}</div>`;
  }
}

// formation windows: one pair is screened once per window; pages show one window at a time
function period(a, b) {
  if (!a || !b) return "–";
  const [ya, ma, da] = a.split("-"), [yb, mb, db] = b.split("-");
  if (ma === "01" && da === "01" && mb === "12" && db === "31") return ya === yb ? ya : `${ya}–${yb.slice(2)}`;
  if (ya === yb && ma === "07" && da === "01" && mb === "12" && db === "31") return `${ya} H2`;
  if (ya === yb && ma === "01" && da === "01" && mb === "06" && db === "30") return `${ya} H1`;
  return `${a.slice(0, 7)} → ${b.slice(0, 7)}`;
}
function windowLabel(w) { return `Formation ${period(w.formation_start, w.formation_end)} · Test ${period(w.test_start, w.test_end)}`; }
function windowPicker(m) {
  const ws = m.windows || [];
  if (ws.length < 2) return "";
  const cur = state.window || m.window;
  return `<span class="win">Window<select id="win-sel" aria-label="Formation window">${ws.map((w) =>
    `<option value="${esc(w.formation_end)}" ${w.formation_end === cur ? "selected" : ""}
      title="Formation ${esc(w.formation_start)} → ${esc(w.formation_end)}, test ${esc(w.test_start || "–")} → ${esc(w.test_end || "–")}">${esc(windowLabel(w))} · ${w.pairs.toLocaleString()} pairs</option>`).join("")}</select></span>`;
}

async function loadMeta() {
  state.meta = await api("meta");
  if (state.source && !state.meta.sources.includes(state.source)) { state.source = null; localSet("source", null); }
  const wins = (state.meta.windows || []).map((w) => w.formation_end);
  if (!wins.includes(state.window)) { state.window = state.meta.window || null; localSet("window", null); }
  const b = document.getElementById("source-badge");
  const srcs = state.meta.sources;
  b.innerHTML = state.meta.source
    ? `<button class="source-pill ${state.meta.source === "demo" ? "demo" : ""}" id="src-btn" title="${srcs.length > 1 ? "Click to switch data source" : "Data source"}">${state.meta.source === "demo" ? "Demo" : "Warehouse"}</button>` : "";
  const m = state.meta;
  document.getElementById("statusbar").innerHTML = m.source ? `
    <span class="${m.source === "demo" ? "warn" : ""}">Environment<b>${m.source === "demo" ? "Demo · synthetic pair results" : "Warehouse"}</b></span>
    ${windowPicker(m)}
    <span>Data versions<b>${m.variants.length}</b></span>
    <span>Risk scenarios<b>${m.scenarios.filter((x) => x.scenario_id !== "hero").length}</b></span>
    <span>As of<b>${esc((m.refreshed_at || "").slice(0, 16).replace("T", " "))} UTC</b></span>
    <span>Metadata<b class="${m.meta_live ? "live" : "snap"}">${m.meta_live ? "Live" : "Snapshot"}</b></span>` : "";
  document.getElementById("win-sel")?.addEventListener("change", (e) => {
    state.window = e.target.value; localSet("window", state.window); state.pairs = null; route();
  });
  document.getElementById("src-btn")?.addEventListener("click", () => {
    if (srcs.length < 2) return;
    state.source = srcs[(srcs.indexOf(state.meta.source) + 1) % srcs.length];
    localSet("source", state.source); state.meta = null; state.pairs = null; route();
  });
}

document.addEventListener("click", (e) => {
  const t = e.target.closest("[data-go]");
  if (t) { e.preventDefault(); location.hash = t.dataset.go; }
});
document.getElementById("glossary-btn").addEventListener("click", () => document.getElementById("glossary").showModal());
document.getElementById("tour-btn").addEventListener("click", () => { if (state.page) startTour(state.page, true); });
document.getElementById("theme-btn").addEventListener("click", () => {
  const dark = document.documentElement.dataset.theme
    ? document.documentElement.dataset.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  document.documentElement.dataset.theme = dark ? "light" : "dark";
  localSet("theme", document.documentElement.dataset.theme);
  route(); // charts read colors from the CSS tokens
});
if (localGet("theme")) document.documentElement.dataset.theme = localGet("theme");
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { if (!document.documentElement.dataset.theme) route(); });
window.addEventListener("hashchange", route);
route();
