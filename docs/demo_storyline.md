# Demo Storyline: Bad Data → Bad Conclusions

## 1. Demo Objective

Demonstrate how poor financial data quality can produce misleading pairs-trading results, and show how validation, cleaning, and traceability help users identify unreliable conclusions before relying on them.

The demo follows three main examples: stock-split adjustments, misleading trading signals, and a delisted security. Together, these examples show why a data platform must do more than ingest prices and calculate performance metrics.

## 2. Demo Story and Scenario Order

### Scenario 1: Stock-Split Adjustments Change the Pair-Screening Funnel

**Question:** Can inconsistent price adjustments change which stock pairs qualify for analysis?

**Finding:** In the prototype, 30 of 37 pairs passed the correlation threshold using the raw-price variant, compared with 35 of 37 using the split-adjusted variant. Only one pair passed cointegration testing in each variant.

**Visual:** A side-by-side screening funnel comparing the raw-price and split-adjusted variants. Show the number of pairs passing each stage and the reasons pairs are rejected.

**Narration:** "A data-cleaning decision changes which pairs enter the strategy. Without stage-level metrics and rejection reasons, we could miss why the results changed."

**Data required:**
- `variant_id`
- `pair_id` or the two security identifiers
- `correlation`
- `cointegration_pvalue`
- `stage`
- `reject_reason`

**Producer:** Pair-screening experiment or curated pair-screening output.

### Scenario 2: A Stock Split Creates a Misleading Trading Signal

**Question:** Can an unadjusted price movement create a signal that would not appear with split-consistent prices?

**Finding:** The prototype identifies an AMD–AVGO example in which the reported Sharpe ratio changes from +0.30 to −0.15 between price variants. The findings associate the misleading signal with AVGO's 2024 stock split and a large artificial price movement.

**Visual:** A before-and-after line chart of the relevant price or z-score series, with the split date marked. If available, overlay the resulting trading signal and indicate where the variants disagree.

**Narration:** "An apparent price shock can trigger a trading signal that reflects a corporate action rather than an economically meaningful price movement."

**Data required:**
- `trade_date`
- Pair identifiers
- `close_unadj` and the split-consistent price
- Returns and z-score
- Signal or position
- Pair-level P&L
- Corporate-action date and split ratio

**Producer:** Staging price transformation and the pair-signal/backtest outputs.

### Scenario 3: A Delisted Security Makes a Losing Strategy Look Profitable

**Question:** Can stale or invalid prices make a strategy appear successful?

**Finding:** For BAC–FRCB, the prototype reports a Sharpe ratio of +1.71 before the delisting cutoff and −2.48 after it. The reported total return also changes dramatically. The findings attribute the misleading results to continued OTC price data for FRCB after First Republic's failure and delisting.

**Visual:** A before-and-after performance comparison, accompanied by a timeline marking the delisting date and the cutoff applied to the data.

**Narration:** "A backtest can look extraordinarily profitable when it continues using invalid post-delisting prices. Applying a documented cutoff changes the conclusion."

**Data required:**
- `security_id` and ticker
- `trade_date`
- `delist_date`
- Price and return
- Sharpe ratio and total return
- Cutoff status or data-quality flag

**Producer:** Staging delisting validation and pair-backtest outputs.

### Scenario 4: Make Every Result Traceable

**Question:** How can users understand why two runs produce different conclusions?

**Visual:** A pipeline diagram showing raw ingestion, staging and validation, curated pair analysis, and reporting. Add a comparison between the two data variants to show where their results diverge.

**Narration:** "The platform connects each conclusion to its source data, transformation rules, validation outcomes, and experiment run. This makes the results easier to investigate and reproduce."

**Data required:**
- `run_id`
- `variant_id`
- Source and `ingested_at`
- Validation check and outcome
- Metric name and value
- Pipeline stage
- Rejection reason, where applicable

**Producer:** Pipeline metadata, data-quality results, and curated experiment outputs. Confirm exact table and column names with the team.

## 3. Pipeline and Decision Flow

```text
Raw price data and corporate actions
                |
                v
       Ingestion and lineage
                |
                v
    Staging and data validation
                |
       +--------+---------+
       |                  |
       v                  v
 Split-consistent     Delisting and
 price handling       quality checks
       |                  |
       +--------+---------+
                |
                v
       Curated pair analysis
                |
                v
 Correlation -> Cointegration
                |
                v
       Signal generation
                |
                v
          Backtesting
                |
                v
     Variant comparison and
       traceable reporting
```

At each decision point, record the input, rule or threshold, result, and rejection reason. Invalid data should be flagged or quarantined according to the agreed contracts rather than silently changing the results.

## 4. Cross-Scenario Demo Flow

1. Establish the baseline: show how many pairs enter and pass the screening funnel.
2. Change the price-data treatment: demonstrate how stock-split handling changes the screening results.
3. Inspect an individual signal: show how an artificial price shock can affect a trading decision.
4. Apply the delisting cutoff: compare the misleading performance with the cleaned result.
5. Trace the result: connect the final metrics to the input data, variant, validation checks, and run.

The main takeaway is that data-quality problems can affect both individual trading decisions and aggregate performance conclusions.

## 5. Follow-Up Work and Open Questions

- Confirm the exact split-adjustment formula and corporate-action handling used by the prototype.
- Agree on the historical price-data source and document differences between providers.
- Define the delisting cutoff and quarantine behavior in the staging contract.
- Confirm stable security identifiers and ticker-validity dates.
- Agree on `variant_id`, `run_id`, and ingestion-lineage fields.
- Ensure screening outputs include stage-level metrics and rejection reasons.
- Confirm which tables or experiment outputs will power each planned visual.
- Keep prototype findings distinct from results produced by the future production pipeline.

## 6. Team Review Checklist

- [ ] All four team members review the storyline and scenario ordering.
- [ ] Every planned visual maps to a summary table or experiment output.
- [ ] Required columns and their producing stages are identified.
- [ ] Findings and numeric examples are checked against the prototype outputs.
- [ ] Follow-up issues are created for unresolved data contracts or implementation gaps.
- [ ] The final demo flow is consistent with the agreed platform architecture.
