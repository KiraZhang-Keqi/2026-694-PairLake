"""#73: cross-source reconciliation check (dq/source_check.py)."""
import datetime as dt

import pandas as pd

from dq.source_check import compare, issues

D = [dt.date(2024, 6, d) for d in (3, 4, 5, 6, 7, 10, 11)]


def frame(ticker, days, closes, filled=None):
    return pd.DataFrame({"ticker": ticker, "trade_date": days, "close": closes,
                         "is_filled": filled or [False] * len(days)})


def test_classifies_each_kind_of_disagreement():
    variant = pd.concat([
        frame("SAME", D, [10.0] * 7),
        frame("BAD", D, [10, 10, 10.2, 10, 10, 10, 10]),                 # 2 % off on one day
        frame("FILL", D, [10, 10, 10, 10, 10, 10, 10], [False, False, True, False, False, False, False]),
        frame("HALT", D, [5.0] * 7),                                      # frozen price the reference does not have
        frame("ONLYV", D, [1.0] * 7),
    ])
    reference = pd.concat([
        frame("SAME", D, [10.003] * 7),                                   # within 0.5 %
        frame("BAD", D, [10.0] * 7),
        frame("FILL", D, [10, 10, 12, 10, 10, 10, 10]),                   # the fill hides a real move
        frame("HALT", D[5:], [6.0, 6.0]),
        frame("ONLYR", D, [1.0] * 7),
    ])
    failed, cov = compare(variant, reference, tolerance=0.005)
    got = {(r.ticker, r.trade_date, r.reason) for r in failed.itertuples()}
    assert got == {("BAD", D[2], "close_diff"), ("FILL", D[2], "filled_vs_real")} | \
        {("HALT", d, "missing_in_reference") for d in D[:5]} | {("HALT", d, "close_diff") for d in D[5:]}
    assert cov["tickers_compared"] == 4
    assert cov["only_in_variant"] == ["ONLYV"] and cov["only_in_reference"] == ["ONLYR"]


def test_one_issue_per_run_of_consecutive_trading_days():
    variant = frame("X", D, [10, 11, 11, 10, 11, 10, 10])               # off on 4, 5 (run) and 10
    reference = frame("X", D, [10.0] * 7)
    failed, _ = compare(variant, reference)
    rows = issues(failed, D, "tiingo_clean_survivors", "yf_clean_survivors", 0.005)
    assert [(r["ticker"], r["date_from"], r["date_to"], r["rows_failed"]) for r in rows] == \
        [("X", D[1], D[2], 2), ("X", D[4], D[4], 1)]
    r = rows[0]
    assert (r["check_name"], r["severity"], r["action"], r["passed"], r["variant_id"]) == \
        ("source_disagreement", "major", "warn", False, "tiingo_clean_survivors")
    assert r["detail"]["reason"] == "close_diff" and r["detail"]["reference_variant"] == "yf_clean_survivors"
    assert r["detail"]["max_abs_rel_diff"] == 0.1


def test_weekend_does_not_split_a_run():
    days = [dt.date(2024, 6, 7), dt.date(2024, 6, 10)]                  # Friday, Monday
    failed, _ = compare(frame("X", days, [11.0, 11.0]), frame("X", days, [10.0, 10.0]))
    rows = issues(failed, D, "v", "r", 0.005)
    assert len(rows) == 1 and rows[0]["rows_failed"] == 2
