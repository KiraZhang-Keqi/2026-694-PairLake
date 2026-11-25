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

    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(curated, "read_window", read_window)
    monkeypatch.setattr(curated, "write_window", write_window)
    monkeypatch.setattr(variants, "registered_variants", lambda _path: variant_ids)
    monkeypatch.setattr(variants, "run_variant", run_variant)
    monkeypatch.setattr(comparison, "compare_variants", compare)

    variants_main([
        "--variants-config", "unused.yml",
        "--sector-csv", "unused.csv",
        "--formation-start", "2022-01-03",
        "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03",
        "--test-end", "2023-12-29",
    ])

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
