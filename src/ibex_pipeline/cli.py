"""Command line: python -m ibex_pipeline {init-db, load-prices, load-fx, returns, report}."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from . import db
from .config import Settings, load_markets


def main(argv: list[str] | None = None) -> int:
    settings = Settings()
    markets = load_markets(settings.markets_csv)
    parser = argparse.ArgumentParser(prog="ibex_pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init-db", help="create the raw schema and tables")
    for name in ("load-prices", "load-fx"):
        p = sub.add_parser(name)
        p.add_argument("--today", type=date.fromisoformat, default=None,
                       help="last day to load (default: the last finished session)")
        if name == "load-prices":
            p.add_argument("--market", choices=sorted(markets), action="append",
                           help="only this market (default: all of them)")
    sub.add_parser("returns", help="PySpark job: daily returns and rolling volatility")
    p = sub.add_parser("report", help="draw the charts from the finished warehouse")
    p.add_argument("--out", type=Path, required=True, help="folder for the PNG and CSV files")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    if args.command == "returns":
        from .spark.returns import run

        run(settings)
        return 0

    if args.command == "report":
        from .report import run

        run(settings, args.out)
        return 0

    with db.connect(settings.conninfo) as conn:
        if args.command == "init-db":
            db.ensure_raw_schema(conn)
        elif args.command == "load-prices":
            from .prices import load_prices

            for code in args.market or markets:
                load_prices(conn, settings, markets[code], today=args.today)
        elif args.command == "load-fx":
            from .fx import load_fx

            load_fx(conn, settings, today=args.today)
    return 0


if __name__ == "__main__":
    sys.exit(main())
