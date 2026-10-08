# How we work

## Picking up an issue
1. Find your work on the Project board: filter by your label (`owner:A` … `owner:D`), start with `P0`, and check the **Prereq** list in the issue — don't start until those are closed (or agree on mock data with their owner).
2. Assign yourself and move the card to **In Progress**.
3. Follow the **Steps**; if a step turns out to be wrong, say so in an issue comment and change the plan there, not silently in code.
4. You're done when every **DoD** bullet is true. Paste the evidence (command output, row counts, screenshot, link to the experiment folder) in the PR or as an issue comment.

## Branches
- `main` is protected: no direct pushes, merge through a PR with 1 approving review.
- Branch name: `feature/<issue#>-short-name`, e.g. `feature/26-price-ingestion`.
  Create it from the issue with:
  `gh issue develop <issue#> --name feature/<issue#>-short-name --checkout`

## Pull requests
1. Fill in the PR template (what / why / how tested / data-quality impact / linked issue).
2. Write `Closes #<issue#>` so the issue closes on merge.
3. One approving review, preferably from someone who owns a different layer.
4. If a table or column changes, update `docs/contracts/` in the same PR and comment on the contract issue.

## Platform rules (from the professor's feedback)
- **Every job takes `--variant`** and writes `variant_id` + `run_id`. Results must be comparable across data variants.
- **Never drop bad rows silently.** Use a DQ check with a severity and an action (`block` / `quarantine` / `fix` / `warn`) and log it through `dq/meta_log.py`.
- **Record why, not only what.** Pair logic writes the stage reached and the reject reason for every pair.
- **Scenario issues** (label `scenario`) must deliver: a before/after table, detection evidence, impact rows in `meta.dq_issue_impact`, and one demo visual + a short narrative in `experiments/scenarios/<name>/README.md`.
- Price/return charts are supporting views only — the headline is how data quality changed the result.

## Changing the board
Edit the spec in `pairlake_issues.py`, run `python3 pairlake_issues.py --migrate --dry-run`, then `--migrate`, then `--map`, and commit the script + `Architecture Map.md` in one PR. Don't hand-edit issue bodies created by the script (comments are fine).

## Never commit
Data files (`*.parquet`, `*.duckdb`, `data/`), `.env`, or any credentials. Also keep `backup/` and `ISSUES_PREVIEW.md` local.
