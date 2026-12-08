"""CLI entrypoint for zephyr-lakehouse."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from lakehouse.bronze_ingest import ingest_bronze_range
from lakehouse.silver_transform import run_silver_transform


def main() -> None:
    parser = argparse.ArgumentParser(prog="zephyr", description="zephyr-lakehouse pipeline CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ing = sub.add_parser("ingest", help="Ingest real Open-Meteo weather + air-quality Bronze partitions")
    p_ing.add_argument("--start-date", default="2025-07-01")
    p_ing.add_argument("--end-date", default="2025-07-14")
    p_ing.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))

    p_sil = sub.add_parser("silver", help="Run PySpark Bronze -> Silver dedupe, validation & quarantine")
    p_sil.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    p_sil.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    p_sil.add_argument("--dt", default=None, help="Optional single partition date YYYY-MM-DD")

    args = parser.parse_args()
    if args.cmd == "ingest":
        res = ingest_bronze_range(args.start_date, args.end_date, args.bronze_dir)
        print(json.dumps(res, indent=2))
    elif args.cmd == "silver":
        res = run_silver_transform(args.bronze_dir, args.silver_dir, execution_date=args.dt)
        print(json.dumps(res.__dict__, indent=2))


if __name__ == "__main__":
    main()
