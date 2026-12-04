"""#67: data variant registry. config/variants.yml -> meta.data_variants (upsert with config_hash).

    python -m dq.variants            # load / update every variant (DAG start), print the table
    python -m dq.variants --check    # exit 1 if the YAML differs from meta (changed hash or missing row)

Jobs resolve their variant with `get_variant(variant_id)`; every Spark job and loader takes `--variant`.
"""
import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

import yaml

from dq import meta_log

VARIANTS_YML = Path(os.getenv(
    "PAIRLAKE_VARIANTS_CONFIG",
    str(Path(__file__).resolve().parents[1] / "config" / "variants.yml"),
))
FIELDS = ("source", "cleaning_profile", "universe_mode", "gap_policy", "split_adjust", "ticker_mapping",
          "dq_exclusions", "description")
SOURCES = ("yfinance", "tiingo")
UNIVERSE_MODES = ("survivors", "pit")


def load(path=VARIANTS_YML):
    """{variant_id: resolved entry with config_hash}; profile values can be overridden per variant."""
    cfg = yaml.safe_load(Path(path).read_text())
    out = {}
    for vid, v in cfg["variants"].items():
        profile = cfg["profiles"][v["cleaning_profile"]]
        entry = {**profile, **v}
        missing = [f for f in FIELDS if f not in entry]
        if missing:
            raise ValueError(f"{vid}: missing {missing}")
        if entry["source"] not in SOURCES or entry["universe_mode"] not in UNIVERSE_MODES:
            raise ValueError(f"{vid}: bad source/universe_mode {entry['source']}/{entry['universe_mode']}")
        if not (entry["gap_policy"] == "none" or entry["gap_policy"].startswith("ffill_")):
            raise ValueError(f"{vid}: bad gap_policy {entry['gap_policy']}")
        entry = {f: entry[f] for f in FIELDS}
        entry["config_hash"] = hashlib.sha256(json.dumps(entry, sort_keys=True).encode()).hexdigest()[:16]
        out[vid] = entry
    return out


def get_variant(variant_id, path=VARIANTS_YML):
    variants = load(path)
    if variant_id not in variants:
        raise SystemExit(f"unknown variant {variant_id!r}; known: {', '.join(variants)}")
    return {"variant_id": variant_id, **variants[variant_id]}


def upsert(variants):
    """Insert new variants, update changed ones (created_at kept); returns {variant_id: 'new'|'changed'|'same'}."""
    status = {}
    with meta_log.connect().cursor() as cur:
        for vid, v in variants.items():
            cur.execute("SELECT config_hash FROM meta.data_variants WHERE variant_id = %s", (vid,))
            row = cur.fetchone()
            status[vid] = "new" if row is None else "same" if row[0] == v["config_hash"] else "changed"
            cur.execute(
                f"""INSERT INTO meta.data_variants (variant_id, {', '.join(FIELDS)}, config_hash)
                    VALUES (%s, {', '.join(['%s'] * len(FIELDS))}, %s)
                    ON CONFLICT (variant_id) DO UPDATE SET
                    {', '.join(f'{f} = EXCLUDED.{f}' for f in FIELDS)}, config_hash = EXCLUDED.config_hash""",
                (vid, *[v[f] for f in FIELDS], v["config_hash"]),
            )
    return status


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--check", action="store_true", help="compare only, do not write")
    args = p.parse_args(argv)
    variants = load()
    if args.check:
        with meta_log.connect().cursor() as cur:
            cur.execute("SELECT variant_id, config_hash FROM meta.data_variants")
            db = dict(cur.fetchall())
        diff = {v: e["config_hash"] for v, e in variants.items() if db.get(v) != e["config_hash"]}
        print("in sync" if not diff else f"out of sync: {diff}")
        return 1 if diff else 0
    for vid, s in upsert(variants).items():
        v = variants[vid]
        print(f"{s:8} {vid:24} {v['source']:9} {v['cleaning_profile']:9} {v['universe_mode']:10} "
              f"split_adjust={v['split_adjust']!s:5} gap={v['gap_policy']:8} ticker_mapping={v['ticker_mapping']!s:5} "
              f"dq_exclusions={v['dq_exclusions']!s:5} hash={v['config_hash']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
