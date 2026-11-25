"""#54: classify every big move flagged in staging with the split table and the second price source.

    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python experiments/split_detection/classify.py

Input   processed/flags/big_moves/ (all yfinance variants), raw/corporate_actions (splits), raw/prices/source=tiingo
Output  experiments/split_detection/report.md, flags.csv; config/price_jump_reviews.csv (read by adjust_prices.py)

A flag is (ticker, trade_date) with |ret_1d| > 40 %. Classes:
  confirmed_split  a split on that day in raw/corporate_actions (expected in the raw profile)
  real_move        no split; Tiingo has the same return (difference <= 2 points) and no split that day
  missing_split    no split in our table, but Tiingo reports one that day
  data_error       no split; Tiingo has a return that differs
  unconfirmed      no split; Tiingo has no return for that day (not downloaded, not listed there, or its first row)
Only real_move rows are kept in the clean profile; the others stay quarantined. Two sources agreeing is strong
evidence, not proof: both may share an upstream error.
"""
import argparse
import datetime as dt
import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
TOL = 0.02
CLASSES = ("confirmed_split", "real_move", "missing_split", "data_error", "unconfirmed")


def classify(con):
    """DataFrame, one row per flag (ticker, trade_date); needs views big, splits, tiingo."""
    return con.execute("""
        WITH f AS (SELECT ticker, trade_date, bool_or(split_on_day) AS split_on_day,
                          max(ret_1d) FILTER (WHERE NOT split_on_day) AS yf_ret,
                          max_by(ret_1d, abs(ret_1d)) AS any_ret, string_agg(DISTINCT variant_id, ' ' ORDER BY variant_id) AS variants
                   FROM big GROUP BY 1, 2),
        t AS (SELECT ticker, trade_date, stock_splits,
                     close * CASE WHEN stock_splits > 0 THEN stock_splits ELSE 1 END
                       / lag(close) OVER (PARTITION BY ticker ORDER BY trade_date) - 1 AS ret
              FROM tiingo)
        SELECT f.ticker, f.trade_date, coalesce(f.yf_ret, f.any_ret) AS ret_1d, t.ret AS tiingo_ret,
               t.stock_splits AS tiingo_split, f.variants,
               CASE WHEN f.split_on_day OR EXISTS (SELECT 1 FROM splits s WHERE s.ticker = f.ticker AND s.ex_date = f.trade_date)
                      THEN 'confirmed_split'
                    WHEN t.stock_splits > 0 THEN 'missing_split'
                    WHEN t.ret IS NULL THEN 'unconfirmed'
                    WHEN abs(t.ret - coalesce(f.yf_ret, f.any_ret)) <= $tol THEN 'real_move'
                    ELSE 'data_error' END AS verdict
        FROM f LEFT JOIN t USING (ticker, trade_date) ORDER BY 1, 2""", {"tol": TOL}).df()


def selftest():
    con = duckdb.connect()
    con.execute("""CREATE TABLE big(ticker VARCHAR, trade_date DATE, ret_1d DOUBLE, split_on_day BOOLEAN, variant_id VARCHAR);
        INSERT INTO big VALUES ('SPL','2024-06-10',-0.9,true,'r'),('REAL','2024-06-10',0.5,false,'c'),
          ('MISS','2024-06-10',-0.5,false,'c'),('ERR','2024-06-10',99.0,false,'c'),('NONE','2024-06-10',0.5,false,'c');
        CREATE TABLE splits(ticker VARCHAR, ex_date DATE); INSERT INTO splits VALUES ('SPL','2024-06-10');
        CREATE TABLE tiingo(ticker VARCHAR, trade_date DATE, close DOUBLE, stock_splits DOUBLE);
        INSERT INTO tiingo SELECT t, DATE '2024-06-07', 100, 0 FROM (VALUES ('SPL'),('REAL'),('MISS'),('ERR')) v(t);
        INSERT INTO tiingo VALUES ('SPL','2024-06-10',10,10),('REAL','2024-06-10',150.5,0),('MISS','2024-06-10',50,2),
          ('ERR','2024-06-10',101,0)""")
    got = dict(classify(con)[["ticker", "verdict"]].values)
    want = {"SPL": "confirmed_split", "REAL": "real_move", "MISS": "missing_split", "ERR": "data_error",
            "NONE": "unconfirmed"}
    assert got == want, got
    print("classify selftest OK")


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--selftest", action="store_true")
    p.add_argument("--out", type=Path, default=HERE)
    p.add_argument("--reviews", type=Path, default=ROOT / "config" / "price_jump_reviews.csv")
    args = p.parse_args()
    if args.selftest:
        return selftest()
    con = duckdb.connect()
    host = os.getenv("MINIO_ENDPOINT", "http://minio:9000").split("://")[-1]
    con.execute(f"""LOAD httpfs; CREATE SECRET (TYPE S3, KEY_ID '{os.environ["MINIO_ROOT_USER"]}',
        SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}', ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    read = lambda path: f"read_parquet('s3://lake/{path}', hive_partitioning = false, union_by_name = true)"
    con.execute(f"CREATE TABLE big AS SELECT * FROM {read('processed/flags/big_moves/variant_id=yf_*/*/*.parquet')}")
    con.execute(f"""CREATE TABLE splits AS SELECT DISTINCT ticker, ex_date FROM
                    {read('raw/corporate_actions/*/*/*.parquet')} WHERE action_type = 'split'""")
    con.execute(f"""CREATE TABLE tiingo AS SELECT DISTINCT ON (ticker, trade_date) * FROM
                    {read('raw/prices/source=tiingo/*/*.parquet')} ORDER BY ticker, trade_date, ingested_at DESC""")
    df = classify(con)
    cov = con.execute("SELECT count(DISTINCT ticker), count(*) FROM tiingo").fetchone()
    counts = df.verdict.value_counts().reindex(CLASSES, fill_value=0)
    args.out.mkdir(parents=True, exist_ok=True)
    df.round(4).to_csv(args.out / "flags.csv", index=False)
    r = df[df.verdict != "confirmed_split"].copy()
    r["evidence"] = [f"yfinance {a:+.4f}, tiingo {b:+.4f}" if b == b else f"yfinance {a:+.4f}, no tiingo return"
                     for a, b in zip(r.ret_1d, r.tiingo_ret)]
    r["trade_date"] = r.trade_date.astype(str).str[:10]
    r[["ticker", "trade_date", "verdict", "evidence"]].to_csv(args.reviews, index=False)
    table = lambda d: "\n".join(["| Ticker | Date | yfinance `ret_1d` | Tiingo return | Class |", "|---|---|---:|---:|---|"]
        + [f"| {x.ticker} | {str(x.trade_date)[:10]} | {x.ret_1d:+.4f} | "
           f"{'' if x.tiingo_ret != x.tiingo_ret else format(x.tiingo_ret, '+.4f')} | {x.verdict} |" for x in d.itertuples()])
    (args.out / "report.md").write_text(
        f"# Split detection report (#54)\n\nGenerated {dt.date.today()} by `classify.py` from `processed/flags/big_moves` "
        f"(yfinance variants), `raw/corporate_actions` and Tiingo raw prices ({cov[0]} tickers, {cov[1]:,} rows).\n\n"
        "A flag is one (ticker, day) with |`ret_1d`| > 40 %. Class definitions: docstring of `classify.py`. Real moves are "
        "kept in the clean profile, the other classes stay quarantined.\n\n| Class | Flags |\n|---|---:|\n"
        + "\n".join(f"| {c} | {n} |" for c, n in counts.items()) + f"\n| **total** | **{len(df)}** |\n\n"
        "## Flags without a split on the day\n\n" + table(r) + "\n\n## Confirmed splits\n\n"
        + table(df[df.verdict == "confirmed_split"]) + "\n\nUnconfirmed means the second source has no return that day, "
        "not that the move is wrong. Two agreeing sources are strong evidence, not proof.\n")
    print(counts.to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main())
