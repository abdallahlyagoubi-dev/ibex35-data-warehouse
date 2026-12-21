"""Command line: python -m ibex_pipeline {init-db, load-prices, load-fx, returns}."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

from . import db
from .config import Settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ibex_pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init-db", help="create the raw schema and tables")
    for name in ("load-prices", "load-fx"):
        p = sub.add_parser(name)
        p.add_argument("--today", type=date.fromisoformat, default=None,
                       help="last day to load (default: today)")
    sub.add_parser("returns", help="PySpark job: daily returns and rolling volatility")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()

    if args.command == "returns":
        from .spark.returns import run

        run(settings)
        return 0

    with db.connect(settings.conninfo) as conn:
        if args.command == "init-db":
            db.ensure_raw_schema(conn)
        elif args.command == "load-prices":
            from .prices import load_prices

            load_prices(conn, settings, today=args.today)
        elif args.command == "load-fx":
            from .fx import load_fx

            load_fx(conn, settings, today=args.today)
    return 0


if __name__ == "__main__":
    sys.exit(main())
