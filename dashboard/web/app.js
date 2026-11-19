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
};
const CHECK = {
  price_jump: "Price jump / split", missing_days: "Missing trading days", ticker_change: "Ticker change (FB → META)",
  universe_filter: "Stock left out of the universe", after_delist: "Prices after delisting",
  source_disagreement: "Two sources disagree", security_resolved: "Unknown security", date_resolved: "Unknown date",
  unique_key: "Duplicate rows", sector_coverage: "Sector missing", security_unknown: "Ticker not in security master",
  delisted_price_coverage: "No prices for a delisted stock",
};
const STAGE = { same_sector: "Same sector", correlated: "Correlated", cointegrated: "Cointegrated", traded: "Traded",
  not_in_universe: "Not in universe" };
const GATE = { same_sector: "Same sector", correlated: "Passed correlation", cointegrated: "Passed cointegration",
  traded: "Traded" };
const ACTION = { block: ["⛔", "blocked"], quarantine: ["🧪", "quarantined"], fix: ["🔧", "fixed"], warn: ["⚠️", "only warned"] };
const ACTION_MEANS = { block: "the load was stopped", quarantine: "the bad rows were moved aside",
  fix: "the pipeline corrected the data", warn: "logged, but the data was used as is" };
const SEV = { critical: "🔴", major: "🟠", minor: "🟡" };
const SCENARIO = { split: "Stock split", ticker: "Ticker change", gaps: "Missing days", survivorship: "Delisted stocks",
  source: "Data source", hero: "All fixes at once" };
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
const action = (a) => (a ? `${ACTION[a]?.[0] || ""} ${ACTION[a]?.[1] || a}` : "–");
const sevBadge = (s) => (s ? `<span class="badge ${s}">${SEV[s] || ""} ${s}</span>` : "");
const actBadge = (a) => (a ? `<span class="badge${a === "fix" ? " good" : a === "block" ? " critical" : ""}">${action(a)}</span>` : "");

function reason(detail) {
  if (!detail) return "passed every gate";
  return detail
    .replace(/n_obs (\d+) < (\d+)/, "only $1 days of history (needs $2)")
    .replace(/corr (-?[\d.]+) < ([\d.]+)/, "correlation $1 is below $2")
    .replace(/coint p ([\d.]+) ≥ ([\d.]+)/, "not cointegrated (p-value $1, needs < $2)")
    .replace(/no entry with .*/, "no trade signal in the test period");
}

// ------------------------------------------------------------------ state + api
const state = { source: localGet("source"), meta: null };
function localGet(k) { try { return localStorage.getItem(`pairlake.${k}`); } catch { return null; } }
function localSet(k, v) { try { v == null ? localStorage.removeItem(`pairlake.${k}`) : localStorage.setItem(`pairlake.${k}`, v); } catch { /* private mode */ } }

async function api(path, params = {}) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v != null && v !== "") q.set(k, v);
  if (state.source) q.set("source", state.source);
  const res = await fetch(`/api/${path}?${q}`);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}

// ------------------------------------------------------------------ building blocks
const $app = () => document.getElementById("app");

function header({ eyebrow, title, lead, steps, label = "How to read this page" }) {
  return `
    ${eyebrow ? `<div class="eyebrow">${eyebrow}</div>` : ""}
    <h1 class="page-title">${title}</h1>
    <p class="lead">${lead}</p>
    ${steps ? `<div class="guide-label">${label}</div>
      <div class="guide" style="--n:${steps.length}">${steps.map((s, i) => `
        <div class="guide-step"><span class="n">${i + 1}</span><div>${s}</div></div>`).join("")}</div>` : ""}
    ${demoNote()}`;
}

function demoNote() {
  return state.meta?.source === "demo"
    ? `<div class="demo-note">🧪 <span><b>Demo data.</b> Pair results are synthetic until the pairs jobs (#39–#43) deliver real ones. The pipeline code that produced them is the real one.</span></div>`
    : "";
}

function section(n, title, text) {
  return `<div class="section-head"><span class="num">${n}</span><div><h2>${title}</h2>${text ? `<p>${text}</p>` : ""}</div></div>`;
}

function table(cols, rows, { empty = "Nothing to show.", rowAttr } = {}) {
  if (!rows.length) return `<div class="table-wrap"><div class="empty">${empty}</div></div>`;
  return `<div class="table-wrap"><table><thead><tr>${cols.map((c) => `<th class="${c.num ? "num" : ""}">${c.label}</th>`).join("")}</tr></thead>
    <tbody>${rows.map((r, i) => `<tr ${rowAttr ? rowAttr(r, i) : ""}>${cols.map((c) => `<td class="${c.num ? "num" : ""}${c.nowrap ? " nowrap" : ""}">${c.html ? c.html(r) : esc(r[c.key] ?? "–")}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}

function infoTip(text) { return `<span class="info" title="${esc(text)}">i</span>`; }

function stat(label, value, sub, tip) {
  return `<div class="card stat"><div class="label">${label}${tip ? infoTip(tip) : ""}</div><div class="value">${value}</div>${sub ? `<div class="sub">${sub}</div>` : ""}</div>`;
}

function baTile(label, a, b, fmtFn, tip) {
  let d = a != null && b != null ? b - a : null;
  if (d != null && Math.abs(d) < 0.0005) d = 0;
  return `<div class="card ba"><div class="label">${label}${tip ? " " + infoTip(tip) : ""}</div>
    <div class="ba-row"><span class="from">${fmtFn(a)}</span><span class="arrow">→</span><span class="to">${fmtFn(b)}</span></div>
    <div class="delta">${d == null ? "&nbsp;" : d === 0 ? "no change" : `change ${d > 0 ? "+" : ""}${fmtFn === pct ? (100 * d).toFixed(1) + " pts" : fmtFn === int ? d : d.toFixed(2)}`}</div></div>`;
}

// ------------------------------------------------------------------ charts (Vega-Lite)
function css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }
function vlConfig() {
  const text2 = css("--text-2"), muted = css("--muted"), border = css("--border");
  return {
    background: null, font: css("--font"), view: { stroke: null },
    axis: { labelColor: muted, titleColor: muted, gridColor: border, domain: false, tickColor: border, labelFontSize: 12,
      titleFontSize: 12, titleFontWeight: 600, labelPadding: 6 },
    legend: { labelColor: text2, titleColor: muted, labelFontSize: 13, symbolType: "circle", orient: "top", labelLimit: 360 },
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
      y: { field: "gate", type: "nominal", sort: order, title: null, axis: { labelFontSize: 13, labelColor: css("--text-2") } },
      yOffset: { field: "variant", sort: [vname(a), vname(b)] },
      x: { field: "pairs", type: "quantitative", title: "Pairs that get through this gate", axis: { tickMinStep: 1, format: "d" } },
      color: { field: "variant", type: "nominal", title: null, scale: AB(a, b), sort: [vname(a), vname(b)] },
      tooltip: [{ field: "variant", title: "Version" }, { field: "gate", title: "Gate" }, { field: "pairs", title: "Pairs" }],
    },
    layer: [
      { mark: { type: "bar", cornerRadiusEnd: 4, height: { band: 0.78 } } },
      { mark: { type: "text", align: "left", dx: 6, fontSize: 12.5, fontWeight: 700 }, encoding: { text: { field: "pairs" }, color: { value: css("--text-2") } } },
    ],
  };
}

function zSpecs(rows, issues, a, b) {
  const data = rows.map((r) => ({ ...r, variant: vname(r.variant_id), z: Math.max(-6, Math.min(6, r.zscore ?? NaN)) }))
    .filter((r) => !Number.isNaN(r.z));
  const color = { field: "variant", type: "nominal", title: null, scale: AB(a, b), sort: [vname(a), vname(b)] };
  const x = { field: "trade_date", type: "temporal", title: null, axis: { format: "%b %Y", labelAngle: 0, tickCount: 8 } };
  const hover = { name: "hover", select: { type: "point", fields: ["trade_date"], nearest: true, on: "pointerover", clear: "pointerout" } };
  const marks = issues.map((m) => ({ ...m, what: `${cname(m.check)} · ${m.ticker}` }));
  const zchart = {
    height: 290,
    layer: [
      { data: { values: [{ y: -2 }, { y: 2 }] }, mark: { type: "rule", strokeDash: [4, 4], color: css("--muted"), opacity: 0.7 }, encoding: { y: { field: "y", type: "quantitative" } } },
      { data: { values: data }, mark: { type: "line", strokeWidth: 2, interpolate: "monotone" },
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
      { data: { values: marks }, mark: { type: "text", align: "left", dx: 5, dy: 2, baseline: "top", color: css("--critical"), fontWeight: 700, fontSize: 12 },
        encoding: { x: { field: "date", type: "temporal" }, y: { value: 2 }, text: { field: "ticker" } } });
  }
  const pos = {
    height: 90, data: { values: rows.map((r) => ({ ...r, variant: vname(r.variant_id) })) },
    mark: { type: "line", strokeWidth: 2, interpolate: "step-after" },
    encoding: { x, color: { ...color, legend: null },
      y: { field: "position", type: "quantitative", title: "Position", scale: { domain: [-1.3, 1.3] },
        axis: { values: [-1, 0, 1], labelExpr: "datum.value == 1 ? 'long' : datum.value == -1 ? 'short' : 'flat'" } },
      tooltip: [{ field: "trade_date", type: "temporal", title: "Date", format: "%Y-%m-%d" }, { field: "variant", title: "Version" }, { field: "position", title: "Position" }] },
  };
  return { zchart, pos };
}

async function closeup(container, pair, a, b) {
  container.innerHTML = `<div class="card chart-card"><div class="chart" id="zc"></div><div class="chart" id="pc"></div>
    <p class="chart-note">Grey dashed lines at ±2: a trade opens when the line crosses them. Red dashed lines: data issues on either stock.
    Lower panel: the position held (long or short the gap, or flat). Where only one color shows, the two versions are identical and the lines overlap.</p></div>`;
  const z = await api("zscore", { pair, a, b });
  if (!z.rows.length) { container.innerHTML = `<div class="table-wrap"><div class="empty">No trading signal for this pair.</div></div>`; return; }
  const { zchart, pos } = zSpecs(z.rows, z.issues, a, b);
  await draw(container.querySelector("#zc"), zchart);
  await draw(container.querySelector("#pc"), pos);
}

// ------------------------------------------------------------------ page: start here
async function pageHome() {
  const o = await api("overview");
  const sc = state.meta.scenarios;
  $app().innerHTML = `
    ${header({
      eyebrow: "Data platform · pairs trading",
      title: "Bad data, bad conclusions.",
      lead: "PairLake runs the same pairs-trading research on several versions of the same stock prices. <b>It shows which data problems change the result, and what the pipeline did to catch them.</b>",
      label: "Where to start",
      steps: [
        `<b>Scenario stories</b>: one real data problem at a time (a stock split, a ticker change, a failed bank), with the result before and after the fix.`,
        `<b>Pipeline &amp; issues</b>: every pipeline run and every failed data check, where it was caught and what was done.`,
        `<b>Pair lookup</b>: pick two stocks and trace their verdict through every version of the data.`,
      ],
    })}
    <div class="grid g4">
      ${stat("Versions of the data", o.variants, "same prices, different fixes", "No fixes · split-adjusted · fully cleaned · + delisted stocks · other source")}
      ${stat("Stock pairs tested", o.pairs, "every same-sector pair")}
      ${stat("Data issues caught", int(o.issues), `${o.critical} critical`, "Failed data-quality checks, one per stock and date range")}
      ${stat("Pairs whose verdict flips", o.flipped, "because of a data issue", "Pass in one version and fail in another, or profit turns into loss")}
    </div>

    <h2 class="sub-title">The stories</h2>
    <p class="sub-lead">Each story compares two versions of the data: <span class="vchip a">before</span> the problem is handled and <span class="vchip b">after</span>.</p>
    <div class="grid g3">
      ${sc.map((s) => {
        const c = o.scenarios[s.scenario_id] || { flipped: 0 };
        return `<a class="card click" href="#/stories/${s.scenario_id}" style="color:inherit;text-decoration:none;display:flex;flex-direction:column">
          <h3>${esc(SCENARIO[s.scenario_id] || s.title)}</h3>
          <p style="flex:1">${esc(s.story)}</p>
          <div style="margin-top:12px;display:flex;flex-wrap:wrap;gap:6px"><span class="vchip a">${esc(vname(s.before_variant))}</span><span class="vchip b">${esc(vname(s.after_variant))}</span></div>
          <div class="card-foot"><span><b>${plural(c.flipped, "pair")}</b> change verdict</span><span class="go">Read →</span></div>
        </a>`;
      }).join("")}
    </div>

    <h2 class="sub-title">What is this tool?</h2>
    <div class="grid g2">
      <div class="card"><h3>An internal data-platform tool</h3><p>For data engineers and quant researchers. Every day it loads stock prices, checks them, cleans them in several ways and runs the same research on each version. Every result carries its data version and run id, so the platform can say <i>why</i> two results differ, which a notebook cannot.</p></div>
      <div class="card"><h3>Pairs trading in one paragraph</h3><p>Two stocks that usually move together have a price gap that swings around its average. When the gap is unusually wide, bet that it closes: buy the cheap one, sell the expensive one. Bad prices (an unadjusted split, a dead stock still quoted) create fake gaps and fake profits.</p></div>
    </div>
    ${foot()}`;
}

function foot() {
  const m = state.meta;
  return `<div class="foot">Data: ${m.source === "demo" ? "demo (mock pair results)" : "warehouse"} · summaries refreshed ${esc((m.refreshed_at || "").slice(0, 16).replace("T", " "))} UTC · meta ${m.meta_live ? "live from PostgreSQL" : "snapshot"}</div>`;
}

// ------------------------------------------------------------------ page: stories
async function pageStories(id) {
  const scs = state.meta.scenarios;
  if (!id || !scs.find((s) => s.scenario_id === id)) { location.replace(`#/stories/${scs[0].scenario_id}`); return; }
  const custom = state.custom && state.custom.id === id ? state.custom : null;
  const d = await api("story", { scenario: id, a: custom?.a, b: custom?.b });
  const s = d.scenario, A = d.stats.a, B = d.stats.b, a = d.a, b = d.b;
  const desc = Object.fromEntries(state.meta.variants.map((v) => [v.variant_id, v.description]));

  // answer paragraph
  const parts = [`<b>${plural(d.n_flip, "pair")}</b> change${d.n_flip === 1 ? "s" : ""} verdict between the two versions${d.touched ? ` (${d.touched} pairs were touched by a logged data issue)` : ""}.`];
  if (A.traded !== B.traded) parts.push(`Pairs that make it to trading: <b>${A.traded} → ${B.traded}</b>.`);
  if (A.sharpe != null && B.sharpe != null) parts.push(`The average Sharpe of the traded pairs ${B.sharpe < A.sharpe ? "drops" : "rises"} from <b>${fmt(A.sharpe)}</b> to <b>${fmt(B.sharpe)}</b>.`);
  const big = d.moved[0];
  if (big && Math.abs(big.d_sharpe) > 0.2) parts.push(`Biggest silent change: <b>${esc(big.pair_id)}</b>, Sharpe ${fmt(big.sharpe_a)} → ${fmt(big.sharpe_b)}, return ${pct(big.total_return_a)} → ${pct(big.total_return_b)}.`);

  const causes = (r) => r.causes.length ? r.causes.map((c) => `<span class="cause">${esc(cname(c.check))} · <b>${esc(c.ticker)}</b> ${esc(c.date)}</span>`).join("") : `<span class="muted">no logged issue</span>`;
  const verdict = (stage, sh) => `${esc(STAGE[stage] || stage)}${sh != null ? ` <span class="muted">· Sharpe ${fmt(sh)}</span>` : ""}`;

  $app().innerHTML = `
    ${header({
      eyebrow: "The story",
      title: "Scenario stories",
      lead: "Each story takes one data problem and runs the same research twice: once with the problem left in (<b>before</b>), once with the pipeline's fix (<b>after</b>).",
      steps: ["Pick a story.", "Read the <b>answer</b>: the result in one paragraph.",
        "Go down the steps: what went wrong → did it change which pairs pass → which pairs flipped → close-up of one pair."],
    })}
    <div class="tabs">${scs.map((x) => `<button class="tab ${x.scenario_id === id ? "on" : ""}" data-go="#/stories/${x.scenario_id}">${esc(SCENARIO[x.scenario_id] || x.scenario_id)}</button>`).join("")}</div>

    <h2 style="font-size:26px;margin-bottom:6px">${esc(d.custom ? "Your own comparison" : s.title)}</h2>
    ${d.custom ? "" : `<p class="sub-lead" style="max-width:820px">${esc(s.story)}</p>`}
    <div class="versus">
      <div class="side a"><div class="who">Before</div><div class="name">${esc(vname(a))}</div><div class="desc">${esc(desc[a] || "")}</div></div>
      <div class="side b"><div class="who">After</div><div class="name">${esc(vname(b))}</div><div class="desc">${esc(desc[b] || "")}</div></div>
    </div>
    <div class="answer"><span class="k">The answer</span>${parts.join(" ")}</div>
    <div class="grid g4">
      ${baTile("Pairs traded", A.traded, B.traded, int)}
      ${baTile("Avg Sharpe of traded pairs", A.sharpe, B.sharpe, fmt, "Return per unit of risk; above 0 = profit")}
      ${baTile("Median return (traded)", A.ret, B.ret, pct)}
      ${baTile("Worst single day", A.worst, B.worst, pct, "The biggest one-day loss of any pair")}
    </div>

    <div class="section">${section(1, "What went wrong in the data", "The data-quality checks that fired: which stock, which date, and what the pipeline did in each version.")}
      ${table([
        { label: "Stock", html: (r) => `<b>${esc(r.ticker)}</b>` },
        { label: "Problem", html: (r) => esc(cname(r.check_name)) },
        { label: "Date", nowrap: true, html: (r) => esc(r.date_from === r.date_to || !r.date_to ? r.date_from : `${r.date_from} → ${r.date_to}`) },
        { label: "Before: pipeline did", html: (r) => actBadge(r.action) },
        { label: "After: pipeline did", html: (r) => r.after_action ? `${actBadge(r.after_action)}${r.after_check ? ` <span class="muted">(${esc(cname(r.after_check).toLowerCase())})</span>` : ""}` : `<span class="badge good">✅ not an issue</span>` },
        { label: "Pairs affected", key: "pairs", num: true },
        { label: "Verdicts changed", key: "flips", num: true },
      ], d.issues, { empty: "No data issue was logged for this comparison." })}
      <p class="table-note">⚠️ only warned = the bad data was used · 🔧 fixed = corrected automatically · 🧪 quarantined = rows moved aside · ⛔ blocked = the load stopped.</p>
    </div>

    <div class="section">${section(2, "Did it change which pairs pass?", `All ${A.pairs === B.pairs ? A.pairs : `${A.pairs} / ${B.pairs}`} same-sector pairs go through three more gates. A gap between the blue and the orange bar means the data problem changed the screening.`)}
      <div class="card chart-card"><div class="chart" id="funnel"></div></div>
    </div>

    <div class="section">${section(3, "Which pairs changed verdict, and why", "A verdict changes when a pair stops at a different gate, or its backtest turns from profit to loss. <b>Caused by</b> links each change to the data issue behind it. Click a pair to open it.")}
      <div class="subtabs"><button class="subtab on" data-sub="flips">Verdict changed (${d.flips.length})</button><button class="subtab" data-sub="moved">Same verdict, different profit (${d.moved.length})</button></div>
      <div id="sub-flips">${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Before", html: (r) => verdict(r.stage_a, r.sharpe_a) },
        { label: "After", html: (r) => verdict(r.stage_b, r.sharpe_b) },
        { label: "Caused by", html: causes },
      ], d.flips, { empty: "No pair changes verdict between these two versions.", rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}</div>
      <div id="sub-moved" hidden>${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Sharpe", html: (r) => `<span style="color:var(--a)">${fmt(r.sharpe_a)}</span> → <span style="color:var(--b)"><b>${fmt(r.sharpe_b)}</b></span>` },
        { label: "Return", html: (r) => `<span style="color:var(--a)">${pct(r.total_return_a)}</span> → <span style="color:var(--b)"><b>${pct(r.total_return_b)}</b></span>` },
        { label: "Caused by", html: causes },
      ], d.moved, { empty: "None.", rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}</div>
    </div>

    <div class="section">${section(4, "Close-up: one pair", "The trading signal of one pair in both versions. Look for where the lines split, usually right at a red data-issue line.")}
      ${d.closeup.length ? `<div class="controls">
          <label class="field">Pair<select id="cu-pair">${d.closeup.map((p) => `<option>${esc(p)}</option>`).join("")}</select></label>
          <button class="btn" id="cu-open">Open in pair lookup →</button></div><div id="cu"></div>`
        : `<div class="table-wrap"><div class="empty">None of the changed pairs was traded in either version, so there is no signal to show.</div></div>`}
    </div>

    <div class="section">
      <details ${d.custom ? "open" : ""}><summary>Compare any two data versions</summary>
        <div class="controls" style="margin-top:10px">
          <label class="field">Before<select id="cx-a">${state.meta.variants.map((v) => `<option value="${v.variant_id}" ${v.variant_id === a ? "selected" : ""}>${esc(vname(v.variant_id))}</option>`).join("")}</select></label>
          <label class="field">After<select id="cx-b">${state.meta.variants.map((v) => `<option value="${v.variant_id}" ${v.variant_id === b ? "selected" : ""}>${esc(vname(v.variant_id))}</option>`).join("")}</select></label>
          <button class="btn primary" id="cx-go">Compare</button>${d.custom ? `<button class="btn" id="cx-reset">Back to the story</button>` : ""}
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

// ------------------------------------------------------------------ page: pipeline
async function pagePipeline() {
  const f = state.pipe || (state.pipe = { variant: "", run_day: "", latest: true });
  const d = await api("pipeline", { variant: f.variant, run_day: f.run_day, latest: f.latest });
  if (!d.kpis) { $app().innerHTML = header({ title: "Pipeline & issues", lead: "No pipeline runs logged yet." }); return; }
  const k = d.kpis;
  const listIssues = d.issues.filter((r) => (!f.sev || r.severity === f.sev) && (!f.flipOnly || r.verdict_changes > 0));
  const shownIssues = f.all ? listIssues : listIssues.slice(0, 12);
  const stateOf = (s) => s.bad || s.critical ? ["var(--critical)", "needs attention"] : s.major ? ["var(--serious)", "issues caught"]
    : s.minor ? ["var(--warning)", "issues caught"] : s.runs ? ["var(--good)", "clean"] : ["var(--border-strong)", "not run"];

  $app().innerHTML = `
    ${header({
      eyebrow: "Tools",
      title: "Pipeline &amp; issues",
      lead: "Every pipeline run and every failed data-quality check: <b>what went wrong, where it was caught, and what the pipeline did about it.</b>",
      steps: ["Check the <b>health numbers</b>: did anything fail or get blocked?", "<b>Pipeline map</b>: which step caught the problems.",
        "<b>Issue list</b>: click a row for details and the pairs it affected.", "At the bottom: pass rate per layer and the run history."],
    })}
    <div class="controls">
      <label class="field">Data version<select id="f-var"><option value="">All versions</option>${d.filters.variants.map((v) => `<option value="${v}" ${v === f.variant ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
      <label class="field">Run day<select id="f-day"><option value="">All days</option>${d.filters.days.map((x) => `<option ${x === f.run_day ? "selected" : ""}>${x}</option>`).join("")}</select></label>
      <label class="toggle"><input type="checkbox" id="f-latest" ${f.latest ? "checked" : ""}> Only the latest run of each task ${infoTip("Hides retries and older daily runs, so each problem shows up once")}</label>
      <span class="muted" style="margin-left:auto;padding-bottom:8px;font-size:13px">Meta ${d.live ? "● live from PostgreSQL" : "○ snapshot"}</span>
    </div>
    <div class="grid g4">
      ${stat("Task runs", int(k.runs))}
      ${stat("Failed or blocked", k.bad, k.latest_problem ? "details below the numbers" : "none", "Failed = the task crashed. Blocked = a critical check stopped the load on purpose.")}
      ${stat("Open data issues", k.issues, Object.entries(k.by_severity).filter(([, n]) => n).map(([s, n]) => `${SEV[s]} ${n} ${s}`).join(" · "))}
      ${stat("Rows quarantined", int(k.quarantined), "moved aside instead of used")}
    </div>
    ${k.latest_problem ? `<p class="table-note">Latest problem run: ${k.latest_problem.status === "blocked" ? "⛔ blocked" : "❌ failed"} <code>${esc(k.latest_problem.task_id)}</code>: ${esc(k.latest_problem.error || "no message")}</p>` : ""}

    <div class="section">${section(1, "Pipeline map: where problems were caught", "The daily pipeline, step 1 to 8. Each card shows how often the step ran and which data issues it caught.")}
      <div class="steps">${d.steps.map((s) => {
        const [color, word] = stateOf(s); const [n, name] = STEPS[s.id] || ["", s.id];
        const bs = [s.bad ? `<span class="badge critical">⛔ ${s.bad} failed/blocked</span>` : "",
          ...["critical", "major", "minor"].map((v) => (s[v] ? `<span class="badge ${v}">${SEV[v]} ${s[v]} ${v}</span>` : ""))].join("");
        return `<div class="step" style="--state:${color}"><div class="k">Step ${n}</div><div class="t">${esc(name)}</div><div class="m">${plural(s.runs, "run")} · ${word}</div>${bs ? `<div class="bs">${bs}</div>` : ""}</div>`;
      }).join("")}</div>
      <div class="legend"><span><i style="background:var(--critical)"></i>needs attention</span><span><i style="background:var(--serious)"></i>major issues</span><span><i style="background:var(--warning)"></i>minor issues</span><span><i style="background:var(--good)"></i>clean</span></div>
    </div>

    <div class="section">${section(2, "Issue list", "Each row is one failed check on one stock and date range, most severe first. <b>Click a row</b> to see what failed and which pairs it affected.")}
      <div class="controls" style="align-items:center">
        <div class="chips">${[["", `All (${d.issues.length})`], ...["critical", "major", "minor"].map((s) => [s, `${SEV[s]} ${s} (${d.issues.filter((r) => r.severity === s).length})`])]
          .map(([s, l]) => `<button class="tab ${f.sev === s || (!f.sev && !s) ? "on" : ""}" data-sev="${s}">${l}</button>`).join("")}</div>
        <label class="toggle" style="padding:0"><input type="checkbox" id="f-flip" ${f.flipOnly ? "checked" : ""}> Only issues that changed a verdict</label>
      </div>
      ${table([
        { label: "Severity", html: (r) => sevBadge(r.severity) },
        { label: "Problem", html: (r) => esc(cname(r.check_name)) },
        { label: "Stock", html: (r) => r.ticker ? `<b>${esc(r.ticker)}</b>` : `<span class="muted">whole dataset</span>` },
        { label: "Date", nowrap: true, html: (r) => esc(r.date_from || "–") },
        { label: "Pipeline did", html: (r) => actBadge(r.action) },
        { label: "Data version", html: (r) => r.variant_id ? esc(vname(r.variant_id)) : `<span class="muted">all (raw)</span>` },
        { label: "Pairs affected", key: "affected_pairs", num: true },
        { label: "Verdicts changed", key: "verdict_changes", num: true },
      ], shownIssues, { empty: "No failed checks match.", rowAttr: (r) => `class="rowlink" data-issue="${r.issue_id}"` })}
      ${listIssues.length > shownIssues.length ? `<div style="text-align:center;margin-top:12px"><button class="btn" id="show-all">Show all ${listIssues.length} issues</button></div>` : ""}
      <div id="issue-detail"></div>
    </div>

    <div class="section">${section(3, "Trends and history", "How healthy each layer is over time, and the log of every run.")}
      <div class="subtabs"><button class="subtab on" data-sub="pass">Checks passed per layer</button><button class="subtab" data-sub="runs">Run history</button></div>
      <div id="sub-pass"><div class="card chart-card"><div class="chart" id="pass"></div><p class="chart-note">Share of data-quality checks that passed, per layer and day. A dip means that layer had problems that day.</p></div></div>
      <div id="sub-runs" hidden>${table([
        { label: "Status", html: (r) => r.status === "success" ? `<span class="badge good">✅ success</span>` : r.status === "blocked" ? `<span class="badge critical">⛔ blocked</span>` : r.status === "failed" ? `<span class="badge critical">❌ failed</span>` : esc(r.status) },
        { label: "Task", html: (r) => `<code>${esc(r.task_id)}</code>` },
        { label: "Data version", html: (r) => r.variant_id ? esc(vname(r.variant_id)) : `<span class="muted">–</span>` },
        { label: "Started", html: (r) => esc((r.started_at || "").slice(0, 16).replace("T", " ")) },
        { label: "Seconds", html: (r) => fmt(r.duration_s, 0), num: true },
        { label: "Rows in", html: (r) => int(r.rows_in), num: true },
        { label: "Rows out", html: (r) => int(r.rows_out), num: true },
        { label: "Quarantined", html: (r) => int(r.rows_quarantined), num: true },
        { label: "Error", html: (r) => r.error ? `<span style="color:var(--critical)">${esc(r.error)}</span>` : "" },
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
    data: { values: d.passrate }, height: 240,
    encoding: { x: { field: "day", type: "temporal", title: null, axis: { format: "%b %d", tickCount: "day" } },
      y: { field: "rate", type: "quantitative", title: "Checks passed", axis: { format: "%" }, scale: { domain: [0, 1] } },
      color: { field: "layer", type: "nominal", title: null, scale: { domain: layers, range: layers.map((l) => LAYER_COLORS[l]) } },
      tooltip: [{ field: "day", type: "temporal", format: "%Y-%m-%d", title: "Day" }, { field: "layer", title: "Layer" },
        { field: "rate", format: ".0%", title: "Passed" }, { field: "checks", title: "Checks" }] },
    mark: { type: "line", strokeWidth: 2, point: { size: 70, filled: true } },
  });
}

async function issueDetail(id) {
  const box = document.getElementById("issue-detail");
  box.innerHTML = `<div class="card detail"><div class="loading" style="padding:10px">Loading…</div></div>`;
  const d = await api("issue", { id });
  const x = d.issue;
  const when = x.date_from && x.date_from !== x.date_to ? `${x.date_from} → ${x.date_to}` : x.date_from || "–";
  box.innerHTML = `<div class="card detail">
    <h3>${sevBadge(x.severity)} ${esc(cname(x.check_name))} · ${x.ticker ? esc(x.ticker) : "whole dataset"}</h3>
    <dl class="kv">
      <dt>When</dt><dd>${esc(when)}</dd>
      <dt>Caught by</dt><dd>step <code>${esc(x.task_id)}</code> on <code>${esc(x.dataset_id)}</code>, ${int(x.rows_failed)} rows</dd>
      <dt>What the pipeline did</dt><dd>${actBadge(x.action)} ${esc(ACTION_MEANS[x.action] || "")}</dd>
      ${x.variant_id ? `<dt>Data version</dt><dd>${esc(vname(x.variant_id))}</dd>` : ""}
      ${x.quarantine_path ? `<dt>Quarantined rows</dt><dd><code>${esc(x.quarantine_path)}</code></dd>` : ""}
    </dl>
    ${d.impact.length ? `<div style="font-weight:650;margin:4px 0 8px">Affected pairs: ${new Set(d.impact.map((r) => r.pair_id)).size}, ${d.impact.filter((r) => r.verdict_changed).length} changed verdict</div>
      ${table([
        { label: "Pair", html: (r) => `<span class="pair-link">${esc(r.pair_id)}</span>` },
        { label: "Hit during", html: (r) => esc(r.stage_affected === "screening" ? "screening (formation window)" : "trading (test window)") },
        { label: "With the issue", html: (r) => `${esc(STAGE[r.stage_before] || r.stage_before)} <span class="muted">· ${fmt(r.sharpe_before)}</span>` },
        { label: "Issue handled", html: (r) => `${esc(STAGE[r.stage_after] || r.stage_after)} <span class="muted">· ${fmt(r.sharpe_after)}</span>` },
        { label: "Verdict", html: (r) => r.verdict_changed ? `<span class="badge major">changed</span>` : `<span class="muted">same</span>` },
      ], d.impact, { rowAttr: (r) => `class="rowlink" data-go="#/pair/${encodeURIComponent(r.pair_id)}"` })}`
      : `<p class="muted" style="font-size:14px">No pair impact recorded: no pair's window overlaps this issue, or the impact job has not run yet.${d.pairs.length ? ` Pairs with this stock: ${d.pairs.slice(0, 12).map((p) => `<a href="#/pair/${encodeURIComponent(p)}">${esc(p)}</a>`).join(", ")}` : ""}</p>`}
    ${x.detail ? `<details><summary>Technical detail</summary><pre class="json">${esc(JSON.stringify(x.detail, null, 2))}</pre></details>` : ""}
  </div>`;
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

// ------------------------------------------------------------------ page: pair lookup
async function pagePair(id) {
  const list = state.pairs || (state.pairs = await api("pairs"));
  if (!id) { location.replace(`#/pair/${encodeURIComponent(list.suggest[0] || list.pairs[0])}`); return; }
  const d = await api("pair", { id });
  const traded = d.verdicts.filter((v) => v.stage === "traded");
  const missing = d.verdicts.filter((v) => v.stage === "not_in_universe");
  const stopped = d.verdicts.filter((v) => v.stage !== "traded" && v.stage !== "not_in_universe");
  const parts = [`<b>${esc(d.pair)}</b> (${esc(d.sector)}) is traded in <b>${traded.length} of ${d.verdicts.length}</b> data versions.`];
  stopped.slice(0, 2).forEach((v) => parts.push(`In <i>${esc(vname(v.variant))}</i> it stops at “${esc(STAGE[v.stage])}”${v.reason ? `: ${esc(reason(v.reason))}` : ""}.`));
  if (missing.length) parts.push(`It does not exist in <i>${esc(missing.map((v) => vname(v.variant)).join(", "))}</i>, where a stock is left out of the universe.`);
  const sh = d.verdicts.filter((v) => v.sharpe != null);
  if (sh.length > 1) {
    const lo = sh.reduce((m, v) => (v.sharpe < m.sharpe ? v : m)), hi = sh.reduce((m, v) => (v.sharpe > m.sharpe ? v : m));
    if (hi.sharpe - lo.sharpe > 0.2) parts.push(`Its Sharpe ranges from <b>${fmt(lo.sharpe)}</b> (${esc(vname(lo.variant))}) to <b>${fmt(hi.sharpe)}</b> (${esc(vname(hi.variant))}).`);
  }
  const nIss = new Set(d.issues.map((i) => `${i.ticker}${i.check}${i.date}`)).size;
  parts.push(nIss ? `${plural(nIss, "data issue")} touched its stocks.` : "No data issue touched its stocks.");
  const [ta, tb] = d.pair.split(":");

  $app().innerHTML = `
    ${header({
      eyebrow: "Tools",
      title: "Pair lookup",
      lead: "Trace one pair of stocks through every version of the data: <b>where it was accepted or rejected, why, and which data issues touched it.</b>",
      steps: ["Pick a pair, or one of the suggestions: pairs whose verdict depends on the data.", "Read the <b>summary</b>, then the verdict in each version.", "Check the data issues on its two stocks and the close-up of its trading signal."],
    })}
    <div class="controls">
      <label class="field">Pair<input type="search" id="pair-in" list="pair-list" value="${esc(d.pair)}" placeholder="e.g. AMD:AVGO" autocomplete="off"></label>
      <datalist id="pair-list">${list.pairs.map((p) => `<option value="${esc(p)}">`).join("")}</datalist>
      <div class="field" style="flex:1">Pairs whose verdict depends on the data<div class="chips">${list.suggest.slice(0, 10).map((p) => `<button class="chip" data-go="#/pair/${encodeURIComponent(p)}">${esc(p)}</button>`).join("")}</div></div>
    </div>
    <div class="answer"><span class="k">Summary</span>${parts.join(" ")}</div>

    <div class="section">${section(1, "Verdict in every data version", "Four gates: same sector → correlated → cointegrated → traded. ● = gate passed. If the rows differ, the conclusion depends on how the data was cleaned.")}
      ${table([
        { label: "Data version", html: (r) => `<b>${esc(vname(r.variant))}</b>` },
        { label: "Gates", html: (r) => `<span class="gates">${[1, 2, 3, 4].map((g) => `<span class="${g <= r.rank ? "on" : "off"}">●</span>`).join("")}</span>` },
        { label: "Got to", html: (r) => esc(STAGE[r.stage] || r.stage) },
        { label: "Why it stopped", html: (r) => r.stage === "not_in_universe" ? `<span class="muted">a stock is excluded in this version</span>` : esc(reason(r.reason)) },
        { label: "Correlation", html: (r) => fmt(r.corr), num: true },
        { label: "Coint. p", html: (r) => fmt(r.p, 3), num: true },
        { label: "Sharpe", html: (r) => fmt(r.sharpe), num: true },
        { label: "Return", html: (r) => pct(r.ret), num: true },
        { label: "Trades", html: (r) => int(r.trades), num: true },
        { label: "Worst day", html: (r) => pct(r.worst), num: true },
      ], d.verdicts)}
      <p class="table-note">Correlation must be ≥ 0.50 to pass gate 2; the cointegration p-value must be below 0.05 to pass gate 3.</p>
    </div>

    <div class="section">${section(2, `Data issues on ${esc(ta)} and ${esc(tb)}`, "Every failed check on either stock, and what the pipeline did about it in each data version.")}
      ${table([
        { label: "Date", key: "date", nowrap: true },
        { label: "Stock", html: (r) => `<b>${esc(r.ticker)}</b>` },
        { label: "Problem", nowrap: true, html: (r) => esc(cname(r.check)) },
        { label: "Severity", html: (r) => sevBadge(r.severity) },
        { label: "Pipeline did", html: (r) => actBadge(r.action) },
        { label: "In data versions", html: (r) => r.variants.length ? r.variants.map((v) => esc(vname(v))).join(", ") : `<span class="muted">all (raw)</span>` },
      ], d.issues, { empty: "No data issue touched these stocks." })}
    </div>

    <div class="section">${section(3, "Close-up: the trading signal", "Supporting view: compare two versions. Pre-selected are the two whose results differ the most.")}
      ${d.signal_variants.length ? `<div class="controls">
          <label class="field"><span><span class="vchip a">blue</span></span><select id="z-a">${d.signal_variants.map((v) => `<option value="${v}" ${v === d.default_a ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
          <label class="field"><span><span class="vchip b">orange</span></span><select id="z-b">${d.signal_variants.map((v) => `<option value="${v}" ${v === d.default_b ? "selected" : ""}>${esc(vname(v))}</option>`).join("")}</select></label>
        </div><div id="zbox"></div>`
        : `<div class="table-wrap"><div class="empty">No trading signal: the pair never passed the cointegration gate, so it was never traded.</div></div>`}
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

// ------------------------------------------------------------------ router + chrome
async function route() {
  const [, page = "", ...rest] = location.hash.replace(/^#/, "").split("/");
  const arg = rest.length ? decodeURIComponent(rest.join("/")) : null;
  const key = { "": "home", stories: "stories", pipeline: "pipeline", pair: "pair" }[page] || "home";
  document.querySelectorAll("#nav a").forEach((a) => a.classList.toggle("active", a.dataset.route === key));
  try {
    if (!state.meta) await loadMeta();
    if (!state.meta.source) {
      $app().innerHTML = `${header({ title: "No data yet", lead: "Run <code>make demo-data</code> for demo data, or run the pipeline and <code>make summaries</code>." })}`;
      return;
    }
    const scrollTop = window.scrollY;
    if (key === "home") await pageHome();
    else if (key === "stories") await pageStories(arg);
    else if (key === "pipeline") await pagePipeline();
    else await pagePair(arg);
    if (state.lastKey === `${key}/${arg}`) window.scrollTo(0, scrollTop); else window.scrollTo(0, 0);
    state.lastKey = `${key}/${arg}`;
  } catch (e) {
    $app().innerHTML = `<div class="error"><b>Something went wrong.</b> ${esc(e.message)}</div>`;
  }
}

async function loadMeta() {
  state.meta = await api("meta");
  if (state.source && !state.meta.sources.includes(state.source)) { state.source = null; localSet("source", null); }
  const b = document.getElementById("source-badge");
  const srcs = state.meta.sources;
  b.innerHTML = state.meta.source
    ? `<button class="source-pill ${state.meta.source === "demo" ? "demo" : ""}" id="src-btn" title="${srcs.length > 1 ? "Click to switch data source" : "Data source"}">${state.meta.source === "demo" ? "🧪 Demo data" : "● Warehouse"}</button>` : "";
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
