"""FloodWatch pipeline CLI.

Examples:
  python -m pipeline.cli seed-sample     # load shipped real sample, run pipeline
  python -m pipeline.cli run-all         # fetch live raw data, transform, alert
  python -m pipeline.cli backfill --days 30
  python -m pipeline.cli status
  python -m pipeline.cli schedule        # built-in scheduler loop (3-min default)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
import time

from app.config import CONFIG
from pipeline.ingest import FetchError
from pipeline.runner import Runner


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(prog="floodwatch", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seed-sample", help="load shipped sample raw data and run the pipeline")
    sub.add_parser("fetch", help="fetch live raw data into the lake raw zone only")
    sub.add_parser("transform", help="re-run transform/quality/alerts from sample bundle")
    sub.add_parser("quality", help="run pipeline from sample and print quality checks")
    sub.add_parser("run-all", help="fetch live, transform, quality-check, alert")
    back = sub.add_parser("backfill", help="fetch a historical window from the source")
    back.add_argument("--days", type=int, default=30)
    sub.add_parser("status", help="show warehouse counts and last run")
    sched = sub.add_parser("schedule", help="built-in scheduler loop")
    sched.add_argument("--interval-minutes", type=int,
                       default=CONFIG.fetch_interval_minutes)
    args = parser.parse_args(argv)
    runner = Runner()
    try:
        if args.command == "seed-sample":
            print(json.dumps(runner.run_all("seed-sample", use_sample=True),
                             default=str, indent=1))
        elif args.command == "fetch":
            bundle = runner.fetch_live()
            ok = [r for r in bundle["source_results"] if r.ok]
            print(f"Fetched raw payloads: {bundle['bronze_rows']} bronze rows "
                  f"for {len(bundle['stations'])} stations from "
                  f"{len(ok)}/{len(bundle['source_results'])} sources "
                  f"into the lake raw zone.")
        elif args.command in ("transform", "quality"):
            result = runner.run_all(args.command, use_sample=True)
            print(json.dumps(result, default=str, indent=1))
        elif args.command == "run-all":
            print(json.dumps(runner.run_all("manual"), default=str, indent=1))
        elif args.command == "backfill":
            since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=args.days)
            print(json.dumps(runner.run_all("backfill", since=since),
                             default=str, indent=1))
        elif args.command == "status":
            print(json.dumps(runner.status(), default=str, indent=1))
        elif args.command == "schedule":
            interval = max(1, args.interval_minutes) * 60
            print(f"Built-in scheduler: run-all every {args.interval_minutes} minutes. "
                  "Ctrl+C to stop. (Airflow DAGs are in airflow/dags for production.)")
            next_due = time.monotonic()
            while True:
                wait = next_due - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                due = next_due
                try:
                    result = runner.run_all("scheduled")
                    print(json.dumps(result, default=str))
                except FetchError as exc:
                    print(f"Fetch failed, will retry next cycle: {exc}")
                next_due = due + interval
                skipped = 0
                while next_due <= time.monotonic():
                    skipped += 1
                    next_due += interval
                if skipped:
                    print(f"Skipped {skipped} tick(s): previous run was still "
                          "going; runs never overlap.")
    except FetchError as exc:
        print(f"Fetch failed: {exc}\nThe dashboard keeps serving the last good data.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
