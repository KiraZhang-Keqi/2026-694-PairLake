# Layer contracts

The schema at every hand-off. If a table or column changes, update the contract **in the same PR** and
comment on the contract issue (see [CONTRIBUTING.md](../../CONTRIBUTING.md)).

| Layer | Contract | Issue | Producer → consumer |
|---|---|---|---|
| Raw (Bronze) | [raw.md](raw.md) | #20 | B (ingestion) → B (cleaning) |
| Staging (Silver) | [staging.md](staging.md) | #21 | B (Spark) → D (pairs), C (warehouse) |
| Curated (Gold) | [curated.md](curated.md) | #22 | D (pairs) → C (warehouse) |
| Warehouse + meta | [warehouse.md](warehouse.md) | #23 | C → A, D (dashboard, impact) |

```
yfinance / SEC / manual seed
  └─ raw/            as delivered, append-only, + source, ingested_at
       └─ processed/ one output per variant_id; close = unadjusted, adj_close per variant
            └─ curated/  pair_funnel (every pair + reject reason), pair_stats, signals, backtest
                 └─ DuckDB star schema (dim_variant, dim_security SCD2, facts)
  quarantine/<layer>/   every removed row + reason      meta.* (PostgreSQL)   runs, checks, issue → pair impact
```

Decisions that came from the notebook prototype ([prototype/FINDINGS.md](../../prototype/FINDINGS.md), #66):

| Finding | Where it is handled |
|---|---|
| yfinance `close` is already split-adjusted (as of download time) | raw: price basis per source; staging: rebuild unadjusted `close` |
| yfinance rewrites history after each split | raw is append-only; staging takes latest `ingested_at` |
| Post-delisting OTC prices wreck pair metrics (FRCB) | staging `pit`: rows after `delist_date` → quarantine `after_delist`; curated `worst_day` |
| Ticker reuse (`FB` is now an ETF) | `dim_security.security_id`; mapping only before `change_date` |
| Verdict flips are invisible without reasons | curated `pair_funnel.reject_reason` + `reject_detail` |
| No real gaps in large caps | gap policy per variant; gaps injected for #74 |
| Stooq CSV blocked | second source left open in raw / variants until #18 |
