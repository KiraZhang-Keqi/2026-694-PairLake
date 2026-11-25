"""Post-load referential-integrity and key checks for curated warehouse facts."""
import argparse
import sys
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from warehouse.common import apply_ddl, connect, db_path
from warehouse.load_curated import ORDER, TABLES

DATE_KEYS = {
    "pair_funnel": "formation_end_key",
    "pair_stats": "formation_end_key",
    "signals": "date_key",
    "backtest": "test_start_key",
}


class Blocked(Exception):
    pass


def _count(con, query, params):
    return int(con.execute(query, params).fetchone()[0])


def check_table(con, table, variant_key):
    fact, grain, _ = TABLES[table]
    where = "f.variant_key = ?"
    params = [variant_key]
    rows_checked = _count(con, f"SELECT count(*) FROM {fact} f WHERE {where}", params)
    results = []

    if table in ("pair_funnel", "pair_stats"):
        failed = _count(
            con,
            f"""SELECT count(*) FROM {fact} f
                LEFT JOIN dim_security a ON a.security_key = f.security_key_a
                LEFT JOIN dim_security b ON b.security_key = f.security_key_b
                WHERE {where} AND (a.security_key IS NULL OR b.security_key IS NULL)""",
            params,
        )
        results.append(("security_resolved", rows_checked, failed))

    if table == "pair_funnel":
        failed = _count(
            con,
            f"""SELECT count(*) FROM {fact} f
                LEFT JOIN dim_sector s ON s.sector_key = f.sector_key
                WHERE {where} AND s.sector_key IS NULL""",
            params,
        )
        results.append(("sector_resolved", rows_checked, failed))

    date_key = DATE_KEYS[table]
    failed = _count(
        con,
        f"""SELECT count(*) FROM {fact} f
            LEFT JOIN dim_date d ON d.date_key = f.{date_key}
            WHERE {where} AND d.date_key IS NULL""",
        params,
    )
    results.append(("date_resolved", rows_checked, failed))

    group = ", ".join(f"f.{column}" for column in grain)
    failed = _count(
        con,
        f"""SELECT count(*) FROM (
                SELECT {group} FROM {fact} f WHERE {where}
                GROUP BY {group} HAVING count(*) > 1
            ) duplicates""",
        params,
    )
    results.append(("unique_key", rows_checked, failed))
    return results


def run_checks(con, variant_id, meta_log, run_id):
    variant = con.execute(
        "SELECT variant_key FROM dim_variant WHERE variant_id = ?", [variant_id]
    ).fetchone()
    if variant is None:
        raise ValueError(f"variant {variant_id!r} not in dim_variant")
    variant_key = variant[0]
    failed = []
    total_rows = 0

    for table in ORDER:
        fact = TABLES[table][0]
        results = check_table(con, table, variant_key)
        if results:
            total_rows += results[0][1]
        for check_name, rows_checked, rows_failed in results:
            passed = rows_failed == 0
            meta_log.log_check(
                run_id,
                f"wh.{fact}",
                check_name,
                "critical",
                "block",
                passed,
                variant_id=variant_id,
                rows_checked=rows_checked,
                rows_failed=rows_failed,
            )
            if not passed:
                failed.append(f"{fact}.{check_name}: {rows_failed} rows")
        print(f"  {fact:<24} {results[0][1] if results else 0} rows checked")

    if failed:
        raise Blocked("; ".join(failed))
    return total_rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--variant", required=True)
    parser.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    parser.add_argument("--db", help=f"DuckDB warehouse file (default {db_path()})")
    args = parser.parse_args(argv)

    from dq import meta_log

    run_id = meta_log.log_run_start(
        "quality_checks_curated" if not args.run_id else None,
        variant_id=args.variant,
        run_id=args.run_id,
    )
    con = None
    try:
        con = connect(args.db, s3=False)
        apply_ddl(con)
        rows = run_checks(con, args.variant, meta_log, run_id)
        meta_log.log_run_end(run_id, rows_in=rows, rows_out=rows, rows_quarantined=0)
        print(f"[quality_checks_curated] run_id={run_id} variant={args.variant}: passed")
        return 0
    except Blocked as exc:
        meta_log.log_run_end(run_id, rows_out=0, status="blocked", error=str(exc))
        print(f"[quality_checks_curated] BLOCKED: {exc}")
        return 2
    except BaseException as exc:
        meta_log.log_run_end(run_id, status="failed", error=repr(exc))
        traceback.print_exc()
        return 1
    finally:
        if con is not None:
            con.close()


if __name__ == "__main__":
    sys.exit(main())
