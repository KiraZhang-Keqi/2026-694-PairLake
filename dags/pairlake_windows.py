"""Window selection and state helpers for the daily PairLake DAG."""
import datetime as dt
import re
import sys
from pathlib import Path

FORMATION_OBSERVATIONS = 252
WEEKLY_SCREEN_DAY = 0
VARIABLE_PREFIX = "pairlake_daily_last_formation"
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _as_date(value):
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value))


def variable_key(variant):
    return f"{VARIABLE_PREFIX}__{variant}"


def weekly_branch_target(logical_date, trading_dates=None):
    screen_date = _as_date(logical_date)
    if screen_date.weekday() == WEEKLY_SCREEN_DAY and (
        trading_dates is None or screen_date in {_as_date(value) for value in trading_dates}
    ):
        return "select_weekly_window"
    return "skip_weekly_screening"


def select_formation_window(logical_date, trading_dates, available_dates,
                           observation_count=FORMATION_OBSERVATIONS):
    """Select a complete trading-session window ending before the test date."""
    test_date = _as_date(logical_date)
    cutoff = test_date - dt.timedelta(days=1)
    trading = sorted({_as_date(value) for value in trading_dates if _as_date(value) <= cutoff})
    if len(trading) < observation_count:
        raise ValueError(
            f"need {observation_count} trading observations through {cutoff}, found {len(trading)}"
        )

    selected = trading[-observation_count:]
    available = {_as_date(value) for value in available_dates}
    missing = [value.isoformat() for value in selected if value not in available]
    if missing:
        raise ValueError(f"processed prices missing for formation trading dates: {', '.join(missing[:10])}")

    return {
        "formation_start": selected[0].isoformat(),
        "formation_end": selected[-1].isoformat(),
        "screening_date": cutoff.isoformat(),
    }


def validate_formation_marker(marker, logical_date):
    if not isinstance(marker, dict):
        raise ValueError("stored formation marker must be an object")
    try:
        start = _as_date(marker["formation_start"])
        end = _as_date(marker["formation_end"])
        screening_date = _as_date(marker["screening_date"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("stored formation marker has invalid dates") from exc
    if start > end:
        raise ValueError("stored formation start is after formation end")
    test_date = _as_date(logical_date)
    if end > screening_date:
        raise ValueError("formation window ends after its screening date")
    if screening_date >= test_date:
        raise ValueError("screening date must be before the daily test date")
    return {
        **marker,
        "formation_start": start.isoformat(),
        "formation_end": end.isoformat(),
        "screening_date": screening_date.isoformat(),
    }


def get_successful_formation(variant, logical_date, get_variable, has_pair_stats):
    stored = get_variable(variable_key(variant))
    if stored is None:
        return None
    markers = stored if isinstance(stored, list) else [stored]
    eligible = []
    for marker in markers:
        if not isinstance(marker, dict) or "screening_date" not in marker:
            raise ValueError("stored formation marker has invalid dates")
        try:
            screening = _as_date(marker["screening_date"])
        except (TypeError, ValueError) as exc:
            raise ValueError("stored formation marker has invalid dates") from exc
        marker = validate_formation_marker(marker, screening + dt.timedelta(days=1))
        if screening < _as_date(logical_date):
            eligible.append(marker)
    if not eligible:
        return None
    marker = max(eligible, key=lambda value: value["screening_date"])
    if not has_pair_stats(variant, marker["formation_start"], marker["formation_end"]):
        raise RuntimeError("stored formation marker has no matching pair_stats output")
    return marker


def record_successful_formation(variant, logical_date, marker, get_variable, set_variable):
    marker = validate_formation_marker(marker, logical_date)
    key = variable_key(variant)
    stored = get_variable(key)
    markers = [] if stored is None else stored if isinstance(stored, list) else [stored]
    if any(not isinstance(value, dict) or "screening_date" not in value for value in markers):
        raise ValueError("stored formation marker has invalid dates")
    markers = [value for value in markers if value["screening_date"] != marker["screening_date"]]
    markers.append(marker)
    set_variable(key, sorted(markers, key=lambda value: value["screening_date"]))
    return marker


def resolve_test_window(marker, logical_date, trading_dates, available_dates):
    """Recompute one formation's test history from its first trading session."""
    marker = validate_formation_marker(marker, logical_date)
    test_date = _as_date(logical_date)
    trading = sorted({_as_date(value) for value in trading_dates})
    if test_date not in trading:
        return marker
    sessions = [day for day in trading if _as_date(marker["formation_end"]) < day <= test_date]
    if not sessions:
        raise ValueError("no test trading sessions after formation")
    available = {_as_date(value) for value in available_dates}
    missing = [day.isoformat() for day in sessions if day not in available]
    if missing:
        raise ValueError(f"processed prices missing for test trading dates: {', '.join(missing[:10])}")
    return {**marker, "test_start": sessions[0].isoformat(), "test_end": test_date.isoformat()}


def check_formation_transition(current, previous, prior_load_succeeded, open_positions):
    """Block a formation change when the preceding trading state is unsafe."""
    same = previous is not None and all(
        current[key] == previous[key] for key in ("formation_start", "formation_end")
    )
    if previous is not None and not prior_load_succeeded:
        raise RuntimeError("previous trading day's curated load has not succeeded")
    if not same and open_positions:
        raise RuntimeError("open positions require carry-forward of their original formation")


def daily_branch_target(logical_date, trading_dates, available_dates, has_formation):
    if not has_formation:
        return "skip_daily_signals_backtest"
    test_date = _as_date(logical_date)
    trading = {_as_date(value) for value in trading_dates}
    if test_date not in trading:
        return "skip_daily_signals_backtest"
    available = {_as_date(value) for value in available_dates}
    if test_date not in available:
        raise ValueError(f"processed prices missing for trading test date {test_date}")
    return "spark_signals_backtest"


def lake_dates_and_price_dates(variant):
    from warehouse.common import LAKE, connect, lake_files

    con = connect(":memory:", s3=True)
    try:
        calendar_files = lake_files(con, f"{LAKE}/processed/calendar/*.parquet")
        if not calendar_files:
            raise RuntimeError("processed trading calendar is missing")
        quoted_files = "[" + ", ".join(
            "'" + path.replace("'", "''") + "'" for path in calendar_files
        ) + "]"
        trading_dates = {
            row[0] for row in con.execute(
                f"SELECT trade_date FROM read_parquet({quoted_files}) WHERE is_trading_day"
            ).fetchall()
        }

        price_files = lake_files(
            con, f"{LAKE}/processed/prices/variant_id={variant}/dt=*/*.parquet"
        )
        available_dates = set()
        for path in price_files:
            match = re.search(r"(?:^|/)dt=(\d{4}-\d{2}-\d{2})(?:/|$)", path.replace("\\", "/"))
            if not match:
                raise ValueError(f"cannot determine trade date from processed price path: {path}")
            available_dates.add(dt.date.fromisoformat(match.group(1)))
        return trading_dates, available_dates
    finally:
        con.close()


def pair_stats_output_exists(variant, formation_start, formation_end):
    from warehouse.common import LAKE, connect, lake_files

    con = connect(":memory:", s3=True)
    try:
        path = (
            f"{LAKE}/curated/pair_stats/variant_id={variant}/"
            f"window={formation_start}_{formation_end}/*.parquet"
        )
        return bool(lake_files(con, path))
    finally:
        con.close()
