import datetime as dt
import unittest

from dags.pairlake_windows import (
    daily_branch_target,
    get_successful_formation,
    record_successful_formation,
    select_formation_window,
    variable_key,
    weekly_branch_target,
)


class PairLakeWindowTests(unittest.TestCase):
    def setUp(self):
        self.trading_dates = []
        current = dt.date(2023, 1, 2)
        while len(self.trading_dates) < 260:
            if current.weekday() < 5:
                self.trading_dates.append(current)
            current += dt.timedelta(days=1)

    def test_selects_252_trading_sessions_before_daily_test_date(self):
        test_date = self.trading_dates[-1] + dt.timedelta(days=1)
        window = select_formation_window(
            test_date,
            self.trading_dates,
            self.trading_dates,
        )

        self.assertEqual(window["formation_start"], self.trading_dates[-252].isoformat())
        self.assertEqual(window["formation_end"], self.trading_dates[-1].isoformat())
        self.assertLess(window["formation_end"], test_date.isoformat())
        self.assertEqual(window["screening_date"], (test_date - dt.timedelta(days=1)).isoformat())

    def test_missing_expected_trading_session_fails_instead_of_shortening_window(self):
        test_date = self.trading_dates[-1] + dt.timedelta(days=1)
        missing = self.trading_dates[-10]

        with self.assertRaisesRegex(ValueError, "processed prices missing"):
            select_formation_window(
                test_date,
                self.trading_dates,
                [date for date in self.trading_dates if date != missing],
            )

    def test_weekly_screen_runs_monday_only(self):
        self.assertEqual(weekly_branch_target("2024-06-10"), "select_weekly_window")
        self.assertEqual(weekly_branch_target("2024-06-11"), "skip_weekly_screening")
        self.assertEqual(
            weekly_branch_target("2024-01-15", {"2024-01-12"}),
            "skip_weekly_screening",
        )

    def test_daily_path_skips_holidays_and_requires_available_trading_data(self):
        trading = {dt.date(2024, 6, 10), dt.date(2024, 6, 11)}
        available = {dt.date(2024, 6, 10)}
        self.assertEqual(
            daily_branch_target("2024-06-09", trading, available, has_formation=True),
            "skip_daily_signals_backtest",
        )
        with self.assertRaisesRegex(ValueError, "missing for trading test date"):
            daily_branch_target("2024-06-11", trading, available, has_formation=True)
        self.assertEqual(
            daily_branch_target("2024-06-10", trading, available, has_formation=False),
            "skip_daily_signals_backtest",
        )

    def test_formation_marker_is_written_only_through_the_success_recording_helper(self):
        marker = {
            "formation_start": "2023-01-02",
            "formation_end": "2023-12-29",
            "screening_date": "2023-12-31",
        }
        stored = {}
        record_successful_formation(
            "yf_raw_survivors",
            "2024-01-01",
            marker,
            lambda key, value: stored.update({key: value}),
        )
        self.assertEqual(stored[variable_key("yf_raw_survivors")], marker)

        resolved = get_successful_formation(
            "yf_raw_survivors",
            "2024-01-02",
            lambda key: stored.get(key),
            lambda variant, start, end: True,
        )
        self.assertEqual(resolved, marker)

    def test_missing_pair_stats_for_saved_window_is_an_error(self):
        marker = {
            "formation_start": "2023-01-02",
            "formation_end": "2023-12-29",
            "screening_date": "2023-12-31",
        }
        with self.assertRaisesRegex(RuntimeError, "no matching pair_stats"):
            get_successful_formation(
                "yf_raw_survivors",
                "2024-01-02",
                lambda key: marker,
                lambda variant, start, end: False,
            )


if __name__ == "__main__":
    unittest.main()
