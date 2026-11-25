"""Issue #38: repeatable raw-data fault injection for failure and silent-DQ demos."""

import argparse
import shutil
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


SCENARIOS = ("price_x100", "dropped_day", "duplicate_day", "corrupt_schema", "corrupt_parquet")


def read_parquet(path):
    return pq.read_table(path).to_pandas()


def write_parquet(df, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)


def corrupt_parquet(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"PAIRLAKE_CORRUPT_PARQUET")


def apply_scenario(df, scenario, ticker, trade_date):
    out = df.copy()
    if scenario == "price_x100":
        mask = (out["ticker"].astype(str).str.upper() == ticker.upper()) & (
            pd.to_datetime(out["trade_date"]).dt.date == trade_date
        )
        if not mask.any():
            raise ValueError(f"{ticker} / {trade_date} not found")
        for column in ("open", "high", "low", "close", "adj_close"):
            if column in out:
                out.loc[mask, column] = out.loc[mask, column] * 100
        return out, int(mask.sum())

    if scenario == "dropped_day":
        mask = (out["ticker"].astype(str).str.upper() == ticker.upper()) & (
            pd.to_datetime(out["trade_date"]).dt.date == trade_date
        )
        if not mask.any():
            raise ValueError(f"{ticker} / {trade_date} not found")
        removed = int(mask.sum())
        out = out.loc[~mask].copy()
        return out, removed

    if scenario == "duplicate_day":
        mask = (out["ticker"].astype(str).str.upper() == ticker.upper()) & (
            pd.to_datetime(out["trade_date"]).dt.date == trade_date
        )
        if not mask.any():
            raise ValueError(f"{ticker} / {trade_date} not found")
        duplicated = out.loc[mask].copy()
        out = pd.concat([out, duplicated], ignore_index=True)
        return out, len(duplicated)

    raise ValueError(f"unknown scenario {scenario}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--input", required=True, help="source Parquet file or directory")
    parser.add_argument("--output", required=True, help="copy destination")
    parser.add_argument("--ticker")
    parser.add_argument("--date", type=pd.Timestamp)
    args = parser.parse_args(argv)

    source = Path(args.input)
    destination = Path(args.output)

    if args.scenario in ("corrupt_parquet",):
        if source.is_dir():
            parquet_files = sorted(source.glob("*.parquet"))
            if not parquet_files:
                raise SystemExit("no Parquet files found")
            corrupt_parquet(destination)
        else:
            shutil.copy2(source, destination)
            corrupt_parquet(destination)
        print(f"corrupt Parquet copy: {destination}")
        return 0

    if args.scenario == "corrupt_schema":
        if source.is_dir():
            raise SystemExit("corrupt_schema requires one Parquet file")
        df = read_parquet(source)
        if "close" in df:
            df = df.drop(columns=["close"])
        write_parquet(df, destination)
        print(f"corrupt schema copy: {destination}")
        return 0

    if not args.ticker or args.date is None:
        parser.error("--ticker and --date are required for silent-data scenarios")
    trade_date = args.date.date()

    if source.is_dir():
        frames = []
        for parquet_file in sorted(source.glob("*.parquet")):
            frames.append(read_parquet(parquet_file))
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        out, changed = apply_scenario(df, args.scenario, args.ticker, trade_date)
        write_parquet(out, destination)
    else:
        df = read_parquet(source)
        out, changed = apply_scenario(df, args.scenario, args.ticker, trade_date)
        write_parquet(out, destination)
    print(f"{args.scenario}: changed={changed} destination={destination}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
