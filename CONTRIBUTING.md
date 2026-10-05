# How we work

## Branches
- `main` is protected: no direct pushes, merge through a PR with 1 approving review.
- Branch name: `feature/<issue#>-short-name`, e.g. `feature/26-price-ingestion`.
  Create it from the issue with:
  `gh issue develop <issue#> --name feature/<issue#>-short-name --checkout`

## Pull requests
1. Fill in the PR template (what / why / how tested / linked issue).
2. Write `Closes #<issue#>` so the issue closes on merge.
3. One approving review, preferably from someone who owns a different layer.
4. If a table or column changes, update `docs/contracts/` in the same PR.

## Never commit
Data files (`*.parquet`, `*.duckdb`, `data/`), `.env`, or any credentials.
