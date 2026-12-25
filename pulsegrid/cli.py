"""Command-line interface: python -m pulsegrid run|serve|report|quality-report|export-gold|reset"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys

from .api import serve
from .pipeline import PulseGrid
from .sources import generate_batch, generate_incremental_batch


def _print_run(result):
    print(f"run_id={result.run_id} batch={result.batch_id} "
          f"status={result.status} duration_ms={result.duration_ms}")
    for key in sorted(result.counts):
        print(f"  {key}: {result.counts[key]}")
    failed = [c for c in result.checks if not c["passed"]]
    print(f"  quality checks: {len(result.checks)} recorded, "
          f"{len(failed)} with findings (see report)")


def _print_quality_report(report):
    latest = report["latest_run"]
    if latest is None:
        print("No runs recorded. Run 'pulsegrid run' first.")
    else:
        print(f"Latest run: {latest['run_id']} batch={latest['batch_id']} "
              f"status={latest['status']}")
    print("Current layer row counts:")
    for name, layer in report["layers"].items():
        print(f"  {name.title()}: {layer['total']:,}")
        for table, count in layer["tables"].items():
            print(f"    {table}: {count:,}")
    duplicates = report["duplicates_skipped"]
    quarantined = report["quarantined_this_run"]
    print("Duplicates skipped (latest run): "
          + (f"{duplicates:,}" if duplicates is not None else "n/a"))
    print("Quarantined (latest run): "
          + (f"{quarantined:,}" if quarantined is not None else "n/a"))
    print(f"Quarantine total: {report['quarantined_total']:,}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="pulsegrid",
                                     description="PulseGrid data fabric")
    parser.add_argument("--db", default=os.environ.get("PULSEGRID_DB",
                                                       "pulsegrid.db"))
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="generate a synthetic batch and run "
                                       "the full medallion pipeline")
    p_run.add_argument("--ticks", type=int, default=120_000)
    p_run.add_argument("--seed", type=int, default=42)
    p_run.add_argument("--incremental", action="store_true",
                       help="run the follow-up incremental batch instead")

    p_serve = sub.add_parser("serve", help="serve the REST API")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8000)

    export = sub.add_parser("export-gold", help="export one-minute OHLCV windows as CSV")
    export.add_argument("--output", required=True, help="new CSV file to create")
    sub.add_parser("report", help="print lineage, quality scorecard, counts")
    p_quality = sub.add_parser("quality-report", help="summarize layer rows and latest run quality")
    p_quality.add_argument("--json", action="store_true", help="emit a JSON object")
    sub.add_parser("reset", help="delete the local database")

    args = parser.parse_args(argv)

    if args.command == "reset":
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(args.db + suffix)
            except FileNotFoundError:
                pass
        print(f"removed {args.db}")
        return 0

    if args.command == "serve":
        serve(args.db, args.host, args.port)
        return 0

    grid = PulseGrid(args.db)
    try:
        if args.command == "run":
            if args.incremental:
                batch = generate_incremental_batch(ticks=args.ticks,
                                                   seed=args.seed + 1)
            else:
                batch = generate_batch(seed=args.seed, ticks=args.ticks)
            print(f"synthetic batch {batch.batch_id}: "
                  f"{len(batch.ticks):,} tick deliveries "
                  f"(injected: {batch.injected})")
            _print_run(grid.run_batch(batch))
            return 0
        if args.command == "export-gold":
            cursor = grid.conn.execute(
                "SELECT symbol, window_start, open, high, low, close, volume, tick_count "
                "FROM gold_ohlcv_1m ORDER BY symbol, window_start")
            try:
                with open(args.output, "x", encoding="utf-8", newline="") as stream:
                    writer = csv.writer(stream)
                    writer.writerow(column[0] for column in cursor.description)
                    writer.writerows(cursor)
            except OSError as exc:
                print(f"Could not export gold windows: {exc}", file=sys.stderr)
                return 1
            return 0

        if args.command == "report":
            print("table counts:")
            for table, count in grid.table_counts().items():
                print(f"  {table}: {count:,}")
            print("\nquality scorecard:")
            for row in grid.query(
                    "SELECT * FROM gold_quality_scorecard ORDER BY check_name"):
                print(f"  {row['check_name']}: pass_rate={row['pass_rate']} "
                      f"({row['passes']}/{row['runs']} runs) "
                      f"last_observed={row['last_observed']}")
            print("\nquarantine by reason:")
            for row in grid.query(
                    "SELECT reason, COUNT(*) AS n FROM quarantine "
                    "GROUP BY reason ORDER BY n DESC"):
                print(f"  {row['reason']}: {row['n']:,}")
            print("\nlatest run manifest:")
            rows = grid.query(
                "SELECT run_id,batch_id,status,duration_ms,counts_json "
                "FROM runs ORDER BY started_ts DESC LIMIT 1")
            if rows:
                r = rows[0]
                print(f"  {r['run_id']} batch={r['batch_id']} "
                      f"status={r['status']} duration_ms={r['duration_ms']}")
                print("  " + json.dumps(json.loads(r["counts_json"]),
                                         indent=2).replace("\n", "\n  "))
            return 0
        if args.command == "quality-report":
            report = grid.quality_report()
            if args.json:
                print(json.dumps(report, indent=2))
            else:
                _print_quality_report(report)
            return 0
    finally:
        grid.close()
    return 1


if __name__ == "__main__":
    sys.exit(main())
