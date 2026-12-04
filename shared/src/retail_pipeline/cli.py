"""Command-line entry point for running pipeline steps without any orchestrator.

    retail-pipeline extract --date 2026-12-01 [--dataset sales]
    retail-pipeline load    --date 2026-12-01 [--dataset sales]
    retail-pipeline report  --date 2026-12-01

Useful for poking at the data by hand, and as a reminder that orchestrators only
schedule and track work; the work itself is plain Python.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date

from retail_pipeline import pipeline, reports, warehouse
from retail_pipeline.config import ConfigError, Settings
from retail_pipeline.datasets import DATASET_NAMES


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="retail-pipeline", description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("extract", "load", "report"))
    parser.add_argument("--date", type=date.fromisoformat, default=date.today(), help="business date (YYYY-MM-DD)")
    parser.add_argument("--dataset", choices=DATASET_NAMES, help="limit to one dataset (default: all)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = _parser().parse_args(argv)
    try:
        settings = Settings.from_env().ensure_dirs()
    except ConfigError as exc:
        logging.error("%s", exc)
        return 2

    names = (args.dataset,) if args.dataset else DATASET_NAMES
    try:
        if args.command == "extract":
            for name in names:
                pipeline.extract(name, args.date, settings)
        elif args.command == "load":
            for name in names:
                pipeline.load(name, args.date, settings)
        else:
            with warehouse.connect(settings.duckdb_path, read_only=True) as con:
                report = reports.build_kpi_report(con, args.date)
            sys.stdout.write(reports.render_markdown(report, "retail-pipeline CLI"))
    except (pipeline.MissingLandingDataError, reports.ReportDataMissingError, warehouse.WarehouseLockedError) as exc:
        logging.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
