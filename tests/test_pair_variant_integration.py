"""Focused #42 tests for final verdicts, variant comparison, and registry."""
import pytest
from pathlib import Path
from unittest.mock import MagicMock, call

from spark_jobs.pair_variant_compare import finalize_funnel, compare_variants
from spark_jobs.pair_variants import (
    main as variants_main, registered_variants, validate_windows,
)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]")
               .appName("pairlake-variant-integration-test")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


def test_registered_variants_and_windows(tmp_path):
    config = tmp_path / "variants.yml"
    config.write_text('''profiles:\n  raw: {split_adjust: false}\nvariants:\n  v1: {source: yfinance, cleaning_profile: raw, universe_mode: survivors}\n  v2: {source: tiingo, cleaning_profile: raw, universe_mode: pit}\n''')
    assert registered_variants(config) == ["v1", "v2"]
    validate_windows("2022-01-03", "2022-12-30", "2023-01-03", "2023-12-29")
    with pytest.raises(ValueError, match="formation_start"):
        validate_windows("2023-01-03", "2023-12-30", "2023-01-03", "2023-12-29")
    with pytest.raises(FileNotFoundError):
        registered_variants(tmp_path / "missing.yml")


@pytest.mark.parametrize("sector_arg, expected", [
    ([], "config/universe_milestone.csv"),
    (["--sector-csv", "custom.csv"], "custom.csv"),
])
def test_candidate_main_uses_explicit_sector_universe(monkeypatch, sector_arg, expected):
    import sys
    from types import SimpleNamespace
    import spark_jobs.common.curated as curated
    import spark_jobs.pair_candidates as candidates

    spark = MagicMock()
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark",
                        SimpleNamespace(get_spark=lambda _: spark))
    monkeypatch.setattr(candidates, "screen_pairs", MagicMock(return_value=(MagicMock(), MagicMock())))
    monkeypatch.setattr(curated, "write_window", MagicMock())
    candidates.main(["--variant", "v1", "--formation-start", "2022-01-03",
                     "--formation-end", "2022-12-30", *sector_arg])
    spark.read.option.return_value.csv.assert_called_once_with(expected)


@pytest.mark.parametrize("policy", ["strict", "permissive"])
def test_candidate_main_passes_unmapped_policy(monkeypatch, policy):
    import sys
    from types import SimpleNamespace
    import spark_jobs.common.curated as curated
    import spark_jobs.pair_candidates as candidates

    spark = MagicMock()
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark",
                        SimpleNamespace(get_spark=lambda _: spark))
    screen = MagicMock(return_value=(MagicMock(), MagicMock()))
    monkeypatch.setattr(candidates, "screen_pairs", screen)
    monkeypatch.setattr(curated, "write_window", MagicMock())
    candidates.main(["--variant", "v1", "--formation-start", "2022-01-03",
                     "--formation-end", "2022-12-30", "--unmapped-ticker-policy", policy])
    assert screen.call_args.kwargs["unmapped_ticker_policy"] == policy


def test_variant_main_defaults_to_milestone_sector_universe(monkeypatch):
    import sys
    from types import SimpleNamespace
    import spark_jobs.pair_variants as variants

    spark = MagicMock()
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark",
                        SimpleNamespace(get_spark=lambda _: spark))
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(functions=MagicMock()))
    monkeypatch.setattr(variants, "registered_variants", lambda _: ["v1"])
    monkeypatch.setattr(variants, "run_variant", MagicMock(side_effect=RuntimeError("stop")))
    with pytest.raises(RuntimeError, match="stop"):
        variants.main(["--formation-start", "2022-01-03", "--formation-end", "2022-12-30",
                       "--test-start", "2023-01-03", "--test-end", "2023-12-29"])
    spark.read.option.return_value.csv.assert_called_once_with("config/universe_milestone.csv")


def test_candidate_screen_reports_missing_sector_tickers(monkeypatch):
    import sys
    from types import SimpleNamespace
    from spark_jobs.pair_candidates import screen_pairs

    column = MagicMock()
    column.__le__.return_value = column
    column.__gt__.return_value = column
    column.__or__.return_value = column
    functions = MagicMock()
    functions.col.return_value = column
    functions.trim.return_value = column
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(functions=functions))
    prices, sectors, scoped, priced, securities, missing = [MagicMock() for _ in range(6)]
    prices.filter.return_value.filter.return_value.select.return_value = scoped
    scoped.filter.return_value.limit.return_value.count.return_value = 0
    scoped.groupBy.return_value.count.return_value.filter.return_value.limit.return_value.count.return_value = 0
    sectors.join.return_value.filter.return_value.limit.return_value.count.return_value = 0
    sectors.groupBy.return_value.agg.return_value.filter.return_value.limit.return_value.count.return_value = 0
    scoped.select.return_value.distinct.return_value = priced
    priced.join.side_effect = [securities, missing]
    securities.filter.return_value.limit.return_value.count.return_value = 0
    missing.orderBy.return_value.limit.return_value.collect.return_value = [
        SimpleNamespace(ticker="ABC"), SimpleNamespace(ticker="XYZ")]
    with pytest.raises(ValueError, match="lack sector mappings: ABC, XYZ"):
        screen_pairs(prices, sectors, variant_id="v1", run_id="run",
                     formation_start="2022-01-03", formation_end="2022-12-30",
                     renames=[])
    priced.join.assert_any_call(securities.select.return_value, "ticker", "left_anti")


def test_candidate_screen_rejects_unknown_unmapped_policy():
    from spark_jobs.pair_candidates import screen_pairs

    with pytest.raises(ValueError, match="unmapped_ticker_policy"):
        screen_pairs(None, None, variant_id="v1", run_id="run",
                     formation_start="2022-01-03", formation_end="2022-12-30",
                     unmapped_ticker_policy="unknown")


def test_finalize_funnel_traded_no_signal_and_rejected(spark):
    from pyspark.sql import functions as F
    funnel = spark.createDataFrame([
        ("v1", "run1", "A:B", "cointegrated", None, None),
        ("v1", "run1", "C:D", "cointegrated", None, None),
        ("v1", "run1", "E:F", "same_sector", "corr_below_threshold", "corr too low"),
    ], "variant_id string, run_id string, pair_id string, stage_reached string, reject_reason string, reject_detail string")\
        .withColumn("formation_end", F.to_date(F.lit("2022-12-30")))
    signals = spark.createDataFrame([
        ("v1", "run1", "A:B", "lb60_in2.0_out0.5", "2023-01-03", "HOLD"),
        ("v1", "run1", "A:B", "lb60_in2.0_out0.5", "2023-01-04", "LONG_SPREAD"),
        ("v1", "run1", "C:D", "lb60_in2.0_out0.5", "2023-01-03", "HOLD"),
        ("v1", "run1", "C:D", "lb60_in2.0_out0.5", "2023-01-04", "HOLD"),
    ], "variant_id string, run_id string, pair_id string, param_set_id string, trade_date string, signal string")
    backtests = spark.createDataFrame([
        ("v1", "run1", "A:B", "lb60_in2.0_out0.5", 2, 1),
        ("v1", "run1", "C:D", "lb60_in2.0_out0.5", 2, 0),
    ], "variant_id string, run_id string, pair_id string, param_set_id string, n_days int, n_trades int")\
        .withColumn("test_start", F.to_date(F.lit("2023-01-03")))

    out = {r.pair_id: r for r in finalize_funnel(funnel, signals, backtests).collect()}
    assert out["A:B"].stage_reached == "traded"
    assert out["A:B"].reject_reason is None
    assert out["C:D"].stage_reached == "cointegrated"
    assert out["C:D"].reject_reason == "no_signal"
    assert out["E:F"].stage_reached == "same_sector"
    assert out["E:F"].reject_reason == "corr_below_threshold"

    missing = backtests.filter(F.col("pair_id") == "A:B")
    with pytest.raises(ValueError, match="missing or inconsistent"):
        finalize_funnel(funnel, signals, missing)


def test_compare_variants_preserves_absence_and_parameter_metrics(spark):
    from pyspark.sql import functions as F
    # Pair A:B traded in v1 but has no signal in v2 and is ABSENT in v3.
    # Pair X:Y was rejected in v1 and never existed in v2/v3.
    funnel = spark.createDataFrame([
        ("v1", "r1", "A:B", "traded", None),
        ("v2", "r2", "A:B", "cointegrated", "no_signal"),
        ("v1", "r1", "X:Y", "same_sector", "corr_below_threshold"),
    ], "variant_id string, run_id string, pair_id string, stage_reached string, reject_reason string")\
        .withColumn("formation_end", F.to_date(F.lit("2022-12-30")))

    params = [(30, 1.5, 0.0), (60, 2.0, 0.5)]
    backtests = spark.createDataFrame([
        ("v1", "A:B", "lb30_in1.5_out0.0", "2023-01-03", 2, 0.12, 1.1, -0.1, -0.05),
        ("v1", "A:B", "lb60_in2.0_out0.5", "2023-01-03", 1, 0.04, 0.6, -0.04, -0.02),
        ("v2", "A:B", "lb30_in1.5_out0.0", "2023-01-03", 0, 0.0, None, 0.0, 0.0),
        ("v2", "A:B", "lb60_in2.0_out0.5", "2023-01-03", 0, 0.0, None, 0.0, 0.0),
    ], "variant_id string, pair_id string, param_set_id string, test_start string, n_trades int, total_return double, sharpe double, max_drawdown double, worst_day double")

    rows = compare_variants(funnel, backtests, ["v1", "v2", "v3"], param_grid=params).collect()
    assert len(rows) == 2 * 3 * 2
    m = {(r.pair_id, r.variant_id, r.param_set_id): r for r in rows}
    assert m["A:B", "v1", "lb30_in1.5_out0.0"].total_return == pytest.approx(0.12)
    assert m["A:B", "v2", "lb30_in1.5_out0.0"].verdict == "no_signal"
    assert m["A:B", "v3", "lb30_in1.5_out0.0"].verdict == "absent_from_variant"
    assert m["A:B", "v3", "lb30_in1.5_out0.0"].present_in_variant is False
    assert m["X:Y", "v1", "lb60_in2.0_out0.5"].verdict == "corr_below_threshold"
    assert all(row.verdict_changed for row in rows)

    missing = backtests.filter(F.col("param_set_id") != "lb30_in1.5_out0.0")
    with pytest.raises(ValueError, match="missing parameter-grid backtest"):
        compare_variants(funnel, missing, ["v1", "v2", "v3"], param_grid=params)


def test_main_scopes_variant_outputs_by_windows_and_grid(monkeypatch):
    import hashlib

    from pyspark.sql import functions as F
    import spark_jobs.common.curated as curated
    import spark_jobs.common.spark as spark_module
    import spark_jobs.pair_variant_compare as comparison
    import spark_jobs.pair_variants as variants

    variant_ids = ["v1", "v2"]
    outputs = [
        tuple(MagicMock(name=f"{variant}_{label}") for label in
              ("funnel", "stats", "signals", "backtest"))
        for variant in variant_ids
    ]
    prices = MagicMock()
    sectors = MagicMock()
    spark = MagicMock()
    spark.read.option.return_value.csv.return_value = sectors
    spark.read.option.return_value.parquet.return_value = prices
    read_window = MagicMock(return_value=MagicMock())
    write_window = MagicMock()
    comparison_frame = MagicMock()
    flips = MagicMock()
    comparison_frame.filter.return_value = flips
    comparison_frame.count.return_value = 12
    flips.count.return_value = 2
    compare = MagicMock(return_value=comparison_frame)
    run_variant = MagicMock(side_effect=outputs)
    verdict_changed = object()
    column = MagicMock(return_value=verdict_changed)

    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(curated, "read_window", read_window)
    monkeypatch.setattr(curated, "write_window", write_window)
    monkeypatch.setattr(variants, "registered_variants", lambda _path: variant_ids)
    monkeypatch.setattr(variants, "run_variant", run_variant)
    monkeypatch.setattr(comparison, "compare_variants", compare)
    monkeypatch.setattr(F, "col", column)

    variants_main([
        "--variants-config", "unused.yml",
        "--sector-csv", "unused.csv",
        "--formation-start", "2022-01-03",
        "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03",
        "--test-end", "2023-12-29",
    ])

    column.assert_called_once_with("verdict_changed")
    comparison_frame.filter.assert_called_once_with(verdict_changed)
    root = "s3a://lake/curated"
    expected_writes = []
    for variant, frames in zip(variant_ids, outputs):
        for label, frame in zip(
            ("pair_funnel", "pair_stats", "signals", "backtest"), frames
        ):
            start, end = (("2022-01-03", "2022-12-30")
                          if label in ("pair_funnel", "pair_stats")
                          else ("2023-01-03", "2023-12-29"))
            suffix = "grid" if label in ("signals", "backtest") else None
            expected_writes.append(
                call(frame, root, label, variant, start, end, suffix=suffix)
            )
    assert write_window.call_args_list == expected_writes
    assert read_window.call_args_list == [
        call(spark, root, "pair_funnel", "v1", "2022-01-03", "2022-12-30"),
        call(spark, root, "backtest", "v1", "2023-01-03", "2023-12-29",
             suffix="grid"),
        call(spark, root, "pair_funnel", "v2", "2022-01-03", "2022-12-30"),
        call(spark, root, "backtest", "v2", "2023-01-03", "2023-12-29",
             suffix="grid"),
    ]

    variant_set = hashlib.sha256("\n".join(sorted(variant_ids)).encode()).hexdigest()[:12]
    comparison_path = comparison_frame.write.mode.return_value.parquet.call_args.args[0]
    assert f"formation=2022-01-03_2022-12-30" in comparison_path
    assert f"test=2023-01-03_2023-12-29" in comparison_path
    assert f"variant_set={variant_set}" in comparison_path


@pytest.mark.parametrize("fails", [False, True])
def test_variant_main_records_success_and_failure(monkeypatch, fails):
    from dq import meta_log
    from pyspark.sql import functions as F
    import spark_jobs.common.curated as curated
    import spark_jobs.common.spark as spark_module
    import spark_jobs.pair_variant_compare as comparison
    import spark_jobs.pair_variants as variants

    spark = MagicMock()
    runner = MagicMock(side_effect=RuntimeError("screening failed") if fails else None)
    if not fails:
        runner.return_value = tuple(MagicMock() for _ in range(4))
    start = MagicMock(return_value="pairlake_variants.v1.manual.2024-06-11.1")
    end = MagicMock()
    monkeypatch.setattr(meta_log, "log_run_start", start)
    monkeypatch.setattr(meta_log, "log_run_end", end)
    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(variants, "registered_variants", lambda _path: ["v1"])
    monkeypatch.setattr(variants, "run_variant", runner)
    monkeypatch.setattr(curated, "read_window", MagicMock(return_value=MagicMock()))
    monkeypatch.setattr(curated, "write_window", MagicMock())
    monkeypatch.setattr(comparison, "compare_variants", MagicMock(return_value=MagicMock()))
    monkeypatch.setattr(F, "col", MagicMock(return_value=object()))
    args = [
        "--variant", "v1", "--log-meta", "--run-id", "pairlake_variants.v1.manual.2024-06-11.1",
        "--formation-start", "2022-01-03", "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03", "--test-end", "2023-12-29",
    ]
    if fails:
        with pytest.raises(RuntimeError, match="screening failed"):
            variants.main(args)
        end.assert_called_once_with(start.return_value, status="failed", error="RuntimeError('screening failed')")
    else:
        variants.main(args)
        end.assert_called_once_with(start.return_value, status="success")
    start.assert_called_once_with("pair_variants", variant_id="v1", run_id=args[4])
    spark.stop.assert_called_once()


@pytest.mark.parametrize("has_candidates,has_stats,fail,warmup,cleanup_fails", [
    (True, True, False, False, False), (True, True, False, True, False),
    (False, False, False, False, False), (True, True, True, False, False),
    (True, True, False, False, True), (True, True, True, False, True),
])
def test_variant_disk_materialization_cleanup(monkeypatch, has_candidates, has_stats, fail, warmup, cleanup_fails):
    import sys
    import types
    import spark_jobs.pair_backtest as backtest
    import spark_jobs.pair_candidates as candidates_module
    import spark_jobs.pair_cointegration as cointegration
    import spark_jobs.pair_signals as signals_module
    import spark_jobs.pair_variant_compare as comparison
    import spark_jobs.pair_variants as variants

    level = object()
    pyspark = types.ModuleType("pyspark")
    pyspark.StorageLevel = types.SimpleNamespace(DISK_ONLY=level)
    sql = types.ModuleType("pyspark.sql")
    sql.functions = MagicMock()
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)

    funnel, updated, stats, signals, results, final = [
        MagicMock(name=name) for name in
        ("funnel", "updated", "stats", "signals", "backtests", "final")
    ]
    funnel.filter.return_value.limit.return_value.count.return_value = int(has_candidates)
    funnel.withColumn.return_value = updated
    stats.limit.return_value.count.return_value = int(has_stats)
    prices, sectors = MagicMock(name="prices"), MagicMock(name="sectors")
    prices.sparkSession.createDataFrame.side_effect = [stats, signals, results]
    if cleanup_fails:
        updated.unpersist.side_effect = RuntimeError("cleanup failed")
    monkeypatch.setattr(candidates_module, "screen_pairs", MagicMock(return_value=(funnel, MagicMock())))
    monkeypatch.setattr(cointegration, "run_cointegration", MagicMock(return_value=(updated, stats)))
    monkeypatch.setattr(signals_module, "run_signals", MagicMock(return_value=signals))
    monkeypatch.setattr(backtest, "run_backtest", MagicMock(return_value=results))
    monkeypatch.setattr(comparison, "finalize_funnel", MagicMock(
        side_effect=RuntimeError("finalization failed") if fail else None,
        return_value=final))
    def run():
        return variants.run_variant(
            prices, sectors, variant_id="v1", run_id="run1",
            formation_start="2022-01-03", formation_end="2022-12-30",
            test_start="2023-01-03", test_end="2023-12-29",
            warmup_from_formation=warmup)

    if cleanup_fails:
        with pytest.raises(RuntimeError, match="cleanup failed") as exc:
            run()
        if fail:
            assert str(exc.value.__context__) == "finalization failed"
    elif fail:
        with pytest.raises(RuntimeError, match="finalization failed"):
            run()
    else:
        assert run() == (final, stats, signals, results)
    if has_stats:
        assert signals_module.run_signals.call_args.kwargs["warmup_start"] == (
            "2022-01-03" if warmup else None)
    for frame in (funnel, updated, stats, signals, results):
        frame.persist.assert_called_once_with(level)
        frame.count.assert_called_once()
    funnel.unpersist.assert_called_once_with(blocking=True)
    updated.unpersist.assert_called_once_with(blocking=True)
    for frame in (stats, signals, results):
        if fail or cleanup_fails:
            frame.unpersist.assert_called_once_with(blocking=True)
        else:
            frame.unpersist.assert_not_called()
    if not fail:
        final.persist.assert_called_once_with(level)
        if cleanup_fails:
            final.unpersist.assert_called_once_with(blocking=True)
        else:
            final.unpersist.assert_not_called()


@pytest.mark.parametrize("write_fails,cleanup_fails", [
    (False, False), (False, True), (True, False), (True, True),
])
def test_variant_main_releases_all_outputs(monkeypatch, write_fails, cleanup_fails):
    import sys
    import types
    import spark_jobs.common.curated as curated
    import spark_jobs.pair_variant_compare as comparison
    import spark_jobs.pair_variants as variants

    sql = types.ModuleType("pyspark.sql")
    sql.functions = MagicMock()
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = sql
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
    spark = MagicMock()
    spark_module = types.ModuleType("spark_jobs.common.spark")
    spark_module.get_spark = MagicMock(return_value=spark)
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark", spark_module)
    outputs = tuple(MagicMock() for _ in range(4))
    if cleanup_fails:
        outputs[-1].unpersist.side_effect = RuntimeError("cleanup failed")
    monkeypatch.setattr(variants, "registered_variants", lambda _: ["v1"])
    runner = MagicMock(return_value=outputs)
    monkeypatch.setattr(variants, "run_variant", runner)
    monkeypatch.setattr(curated, "write_window", MagicMock(
        side_effect=RuntimeError("write failed") if write_fails else None))
    monkeypatch.setattr(curated, "read_window", MagicMock(return_value=MagicMock()))
    monkeypatch.setattr(comparison, "compare_variants", MagicMock(return_value=MagicMock()))
    args = [
        "--formation-start", "2022-01-03", "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03", "--test-end", "2023-12-29",
        "--warmup-from-formation",
        "--unmapped-ticker-policy", "permissive",
    ]
    if write_fails or cleanup_fails:
        with pytest.raises(RuntimeError, match="cleanup failed" if cleanup_fails else "write failed") as exc:
            variants.main(args)
    else:
        variants.main(args)
    if cleanup_fails and write_fails:
        assert str(exc.value.__context__) == "write failed"
    assert runner.call_args.kwargs["warmup_from_formation"] is True
    assert runner.call_args.kwargs["unmapped_ticker_policy"] == "permissive"
    for frame in outputs:
        frame.unpersist.assert_called_once_with(blocking=True)
    spark.stop.assert_called_once()


def test_variant_releases_frame_when_materialization_fails(monkeypatch):
    import spark_jobs.pair_candidates as candidates
    import spark_jobs.pair_variants as variants

    prices = MagicMock()
    funnel = MagicMock()
    funnel.count.side_effect = RuntimeError("materialization failed")
    monkeypatch.setattr(candidates, "screen_pairs", lambda *args, **kwargs: (funnel, None))
    with pytest.raises(RuntimeError, match="materialization failed"):
        variants.run_variant(
            prices, MagicMock(), variant_id="v1", run_id="run",
            formation_start="2022-01-03", formation_end="2022-12-30",
            test_start="2023-01-03", test_end="2023-12-29")
    funnel.unpersist.assert_called_once_with(blocking=True)


@pytest.mark.parametrize("fails", [False, True])
def test_variant_outputs_survive_cache_loss_and_release_resources(spark, monkeypatch, fails):
    import spark_jobs.pair_backtest as backtest
    import spark_jobs.pair_candidates as candidates
    import spark_jobs.pair_cointegration as cointegration
    import spark_jobs.pair_signals as signals
    import spark_jobs.pair_variant_compare as comparison
    import spark_jobs.pair_variants as variants

    def frame(name):
        return spark.range(2).selectExpr(f"id as {name}")

    monkeypatch.setattr(candidates, "screen_pairs", lambda prices, *args, **kwargs: (
        prices.selectExpr("price as funnel_id", "CAST(NULL AS STRING) AS reject_reason"), None))
    monkeypatch.setattr(cointegration, "run_cointegration",
                        lambda prices, funnel, *args, **kwargs: (
                            funnel.selectExpr("funnel_id + 20 as updated"),
                            funnel.selectExpr("funnel_id + 10 as stats")))
    monkeypatch.setattr(signals, "run_signals",
                        lambda prices, stats, **kwargs: stats.selectExpr("stats + 30 as signals"))
    monkeypatch.setattr(backtest, "run_backtest",
                        lambda signals, stats, **kwargs: signals.selectExpr("signals + 40 as backtests"))
    if fails:
        monkeypatch.setattr(comparison, "finalize_funnel", MagicMock(side_effect=RuntimeError("failed")))
    else:
        monkeypatch.setattr(comparison, "finalize_funnel",
                            lambda updated, *args: updated.selectExpr("updated + 50 as final"))

    persistent = spark.sparkContext._jsc.sc().getPersistentRDDs()
    before = persistent.size()
    outputs = ()
    try:
        if fails:
            with pytest.raises(RuntimeError, match="failed"):
                variants.run_variant(
                    frame("price"), frame("sector"), variant_id="v1", run_id="run",
                    formation_start="2022-01-03", formation_end="2022-12-30",
                    test_start="2023-01-03", test_end="2023-12-29")
        else:
            outputs = variants.run_variant(
                frame("price"), frame("sector"), variant_id="v1", run_id="run",
                formation_start="2022-01-03", formation_end="2022-12-30",
                test_start="2023-01-03", test_end="2023-12-29")
            expected = [[row[0] for row in output.orderBy(output.columns[0]).collect()]
                        for output in outputs]
            assert expected == [[70, 71], [10, 11], [40, 41], [80, 81]]
            assert spark.sparkContext._jsc.sc().getPersistentRDDs().size() == before + 4
            spark.catalog.clearCache()
            assert [[row[0] for row in output.orderBy(output.columns[0]).collect()]
                    for output in outputs] == expected
    finally:
        for output in outputs:
            output.unpersist(blocking=True)
    assert spark.sparkContext._jsc.sc().getPersistentRDDs().size() == before
