"""Local synthetic Spark tests for PairLake issue #39.

Run at repository root: python -m pytest -q tests/test_pair_candidates.py
"""
from datetime import date, timedelta

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.pair_candidates import screen_pairs


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("PairLake-Issue39-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def input_data(spark):
    # A/B: perfectly positively correlated; A/C: perfectly negatively
    # correlated; X: different sector; SHORT: insufficient aligned history.
    a = [0.01, 0.03, -0.02, 0.04, -0.01, 0.02]
    rows = []
    for index, value in enumerate(a):
        day = date(2022, 1, 3) + timedelta(days=index)
        for ticker, ret in [("A", value), ("B", 2 * value),
                            ("C", -value), ("X", value)]:
            rows.append((ticker, day, float(ret), 100.0, "test_variant"))
        if index < 2:
            rows.append(("SHORT", day, float(value), 100.0, "test_variant"))
    # Other variant must not affect this run's screening
    rows.append(("EXTRA", date(2022, 1, 3), 0.01, 100.0, "other_variant"))
    prices = spark.createDataFrame(
        rows, ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"]
    )
    sectors = spark.createDataFrame(
        [("A", "Tech"), ("B", "Tech"), ("C", "Tech"),
         ("SHORT", "Tech"), ("X", "Healthcare"),
         ("EXTRA", "Tech")], ["ticker", "sector"]
    )
    return prices, sectors


def screening(spark):
    prices, sectors = input_data(spark)
    return screen_pairs(
        prices, sectors, variant_id="test_variant", run_id="synthetic-run",
        formation_start="2022-01-03", formation_end="2022-01-08",
        corr_threshold=0.8, min_observations=4,
    )


def test_same_sector_and_funnel_reasons(spark):
    funnel, candidates = screening(spark)
    got = {r.pair_id: r.asDict() for r in funnel.collect()}
    assert set(got) == {"A:B", "A:C", "A:SHORT", "B:C", "B:SHORT", "C:SHORT"}
    assert got["A:B"]["stage_reached"] == "correlated"
    assert got["A:B"]["reject_reason"] is None
    assert got["A:C"]["reject_reason"] == "corr_below_threshold"
    assert got["B:C"]["reject_reason"] == "corr_below_threshold"
    assert all(got[p]["reject_reason"] == "insufficient_history"
               for p in ["A:SHORT", "B:SHORT", "C:SHORT"])
    assert {r.pair_id for r in candidates.collect()} == {"A:B"}
    assert got["A:B"]["variant_id"] == "test_variant"
    assert got["A:B"]["run_id"] == "synthetic-run"
    assert got["A:B"]["corr"] == pytest.approx(1.0, abs=1e-10)
    assert got["A:C"]["corr"] == pytest.approx(-1.0, abs=1e-10)


def test_invalid_price_blocks(spark):
    prices, sectors = input_data(spark)
    bad = spark.createDataFrame(
        [("A", date(2022, 1, 4), 0.02, -1.0, "test_variant")],
        prices.schema,
    )
    with pytest.raises(ValueError, match="staging contract violated"):
        screen_pairs(
            prices.union(bad), sectors,
            variant_id="test_variant", run_id="bad-price",
            formation_start="2022-01-03", formation_end="2022-01-08",
            min_observations=4,
        )


def test_missing_return_history_is_not_overcounted(spark):
    # Verify that missing returns are excluded from the paired-return
    # count, even when aligned price observations are available.
    rows = []
    for i, (a, b) in enumerate([
        (0.01, 0.02), (0.03, 0.06),
        (None, 0.05), (0.04, None), (None, None), (0.02, None),
    ]):
        day = date(2022, 1, 3) + timedelta(days=i)
        rows.extend([
            ("A", day, a, 100.0, "test_variant"),
            ("B", day, b, 100.0, "test_variant"),
        ])
    prices = spark.createDataFrame(rows, ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"])
    sectors = spark.createDataFrame([("A", "Tech"), ("B", "Tech")], ["ticker", "sector"])
    funnel, candidates = screen_pairs(
        prices, sectors, variant_id="test_variant", run_id="missing-return",
        formation_start="2022-01-03", formation_end="2022-01-08",
        corr_threshold=0.8, min_observations=4,
    )
    row = funnel.collect()[0]
    assert row.n_obs == 6
    assert row.n_return_obs == 2
    assert row.reject_reason == "insufficient_history"

    assert row.reject_detail is not None
    assert "valid paired returns=2" in row.reject_detail
    assert candidates.count() == 0


def test_duplicate_ticker_date_blocks(spark):
    """Duplicate prices for one ticker/date must be rejected."""
    from datetime import date
    import pytest

    prices = spark.createDataFrame(
        [
            ("A", date(2022, 1, 3), 0.01, 100.0, "test_variant"),
            ("A", date(2022, 1, 3), 0.02, 101.0, "test_variant"),
            ("B", date(2022, 1, 3), 0.03, 200.0, "test_variant"),
        ],
        ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"]
    )

    sectors = spark.createDataFrame(
        [("A", "Tech"), ("B", "Tech")],
        ["ticker", "sector"]
    )

    with pytest.raises(ValueError, match="duplicate ticker-date"):
        screen_pairs(
            prices,
            sectors,
            variant_id="test_variant",
            run_id="duplicate-test",
            formation_start="2022-01-03",
            formation_end="2022-01-03",
            min_observations=2,
        )


def test_tickers_without_sector_are_left_out(spark, capsys):
    """Priced tickers missing from the sector file are skipped, not fatal."""
    prices, sectors = input_data(spark)
    sectors = sectors.filter("ticker != 'C'")  # C has prices, no sector row
    funnel, candidates = screen_pairs(
        prices, sectors, variant_id="test_variant", run_id="unmapped-run",
        formation_start="2022-01-03", formation_end="2022-01-08",
        corr_threshold=0.8, min_observations=4, unmapped_ticker_policy="permissive",
    )
    pairs = {r.pair_id for r in funnel.select("pair_id").collect()}
    assert pairs and not any("C" in p.split(":") for p in pairs)
    assert "A:B" in {r.pair_id for r in candidates.select("pair_id").collect()}
    assert "1 priced tickers are not in the sector file" in capsys.readouterr().out


def test_old_ticker_takes_the_new_tickers_sector(spark, capsys):
    """#75: without ticker mapping the old ticker (here OLD_A, renamed to A) is screened in A's sector, not dropped."""
    prices, sectors = input_data(spark)
    old = prices.filter("ticker = 'A'").withColumn("ticker", F.lit("OLD_A"))
    prices = prices.unionByName(old)
    funnel, _ = screen_pairs(
        prices, sectors, variant_id="test_variant", run_id="rename-run",
        formation_start="2022-01-03", formation_end="2022-01-08",
        corr_threshold=0.8, min_observations=4, renames=[("OLD_A", "A")],
    )
    pairs = {r.pair_id for r in funnel.select("pair_id").collect()}
    assert {"A:OLD_A", "B:OLD_A", "C:OLD_A"} <= pairs
    assert not any("X" in p.split(":") and "OLD_A" in p.split(":") for p in pairs), "other sector"
    assert "not in the sector file" not in capsys.readouterr().out
    # no known rename, or a new ticker outside the sector file: the old ticker is left out, as before
    for renames in ([("OLD_A", "NOT_LISTED")], []):
        funnel, _ = screen_pairs(
            prices, sectors, variant_id="test_variant", run_id="rename-run",
            formation_start="2022-01-03", formation_end="2022-01-08",
            corr_threshold=0.8, min_observations=4, renames=renames,
            unmapped_ticker_policy="permissive",
        )
        assert not any("OLD_A" in r.pair_id for r in funnel.select("pair_id").collect())
    # an old ticker the sector file already lists keeps its own sector
    listed = sectors.unionByName(spark.createDataFrame([("OLD_A", "Healthcare")], ["ticker", "sector"]))
    funnel, _ = screen_pairs(
        prices, listed, variant_id="test_variant", run_id="rename-run",
        formation_start="2022-01-03", formation_end="2022-01-08",
        corr_threshold=0.8, min_observations=4, renames=[("OLD_A", "A")],
    )
    assert {r.pair_id for r in funnel.select("pair_id").collect() if "OLD_A" in r.pair_id} == {"OLD_A:X"}


@pytest.mark.parametrize("policy", ["strict", "permissive"])
def test_conflicting_sector_mappings_block(spark, policy):
    """Conflicting classifications must not be silently selected."""
    from datetime import date
    import pytest

    prices = spark.createDataFrame(
        [
            ("A", date(2022, 1, 3), 0.01, 100.0, "test_variant"),
            ("B", date(2022, 1, 3), 0.02, 200.0, "test_variant"),
        ],
        ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"]
    )

    sectors = spark.createDataFrame(
        [
            ("A", "Technology"),
            ("A", "Financials"),
            ("B", "Technology"),
        ],
        ["ticker", "sector"]
    )

    with pytest.raises(ValueError, match="conflicting sector mappings"):
        screen_pairs(
            prices,
            sectors,
            variant_id="test_variant",
            run_id="sector-test",
            formation_start="2022-01-03",
            formation_end="2022-01-03",
            min_observations=2,
            unmapped_ticker_policy=policy,
        )


def test_missing_sector_reports_tickers_without_dropping_them(spark):
    prices, sectors = input_data(spark)
    sectors = sectors.filter(sectors.ticker != "SHORT")
    with pytest.raises(ValueError, match="lack sector mappings: SHORT"):
        screen_pairs(
            prices, sectors, variant_id="test_variant", run_id="missing-sector",
            formation_start="2022-01-03", formation_end="2022-01-08",
            min_observations=4,
        )


def test_screening_parquet_roundtrip(spark, tmp_path):
    """Screening outputs survive writing to and reading from Parquet."""
    from datetime import date, timedelta

    rows = []
    for i in range(6):
        day = date(2022, 1, 3) + timedelta(days=i)
        rows.extend([
            ("A", day, (i + 1) / 100.0, 100.0 + i, "test_variant"),
            ("B", day, (i + 1) / 50.0, 200.0 + i, "test_variant"),
        ])

    prices = spark.createDataFrame(
        rows,
        ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"],
    )

    prices_root = tmp_path / "prices"
    prices.write.mode("overwrite").partitionBy("variant_id").parquet(
        str(prices_root)
    )

    loaded_prices = (
        spark.read
        .option("basePath", str(prices_root))
        .parquet(str(prices_root / "variant_id=test_variant"))
    )

    assert "variant_id" in loaded_prices.columns

    sectors = spark.createDataFrame(
        [("A", "Technology"), ("B", "Technology")],
        ["ticker", "sector"],
    )

    funnel, candidates = screen_pairs(
        loaded_prices,
        sectors,
        variant_id="test_variant",
        run_id="roundtrip-test",
        formation_start="2022-01-03",
        formation_end="2022-01-08",
        corr_threshold=0.8,
        min_observations=4,
    )

    output_root = tmp_path / "curated"
    funnel_path = output_root / "pair_funnel_screening"
    candidate_path = output_root / "pair_candidates"

    funnel.write.mode("overwrite").parquet(str(funnel_path))
    candidates.write.mode("overwrite").parquet(str(candidate_path))

    loaded_funnel = spark.read.parquet(str(funnel_path))
    loaded_candidates = spark.read.parquet(str(candidate_path))

    assert loaded_funnel.count() == 1
    assert loaded_candidates.count() == 1

    row = loaded_funnel.collect()[0]

    assert row.pair_id == "A:B"
    assert row.variant_id == "test_variant"
    assert row.run_id == "roundtrip-test"
    assert row.n_obs == 6
    assert row.n_return_obs == 6
    assert abs(row.corr - 1.0) < 1e-10
    assert row.reject_reason is None
    assert row.stage_reached == "correlated"


@pytest.mark.parametrize("policy", ["strict", "permissive"])
def test_null_sector_mapping_conflict_blocks(spark, policy):
    """A priced ticker with NULL and valid sectors must be rejected."""

    from pyspark.sql import functions as F

    # Minimal staging prices for two tickers.
    prices = spark.createDataFrame(
        [
            ("A", "2023-01-03", 0.01, 100.0, "v1"),
            ("B", "2023-01-03", 0.02, 200.0, "v1"),
            ("A", "2023-01-04", 0.03, 103.0, "v1"),
            ("B", "2023-01-04", 0.04, 208.0, "v1"),
        ],
        ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"],
    ).withColumn("trade_date", F.to_date("trade_date"))

    # A has both a legitimate sector and a NULL mapping.
    sectors = spark.createDataFrame(
        [
            ("A", "Technology"),
            ("A", None),
            ("B", "Technology"),
        ],
        ["ticker", "sector"],
    )

    with pytest.raises(ValueError, match="null or blank sector mappings"):
        screen_pairs(
            prices,
            sectors,
            variant_id="v1",
            run_id="test-null-sector",
            formation_start="2023-01-03",
            formation_end="2023-01-04",
            corr_threshold=0.0,
            unmapped_ticker_policy=policy,
            min_observations=2,
        )