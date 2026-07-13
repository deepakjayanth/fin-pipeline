#!/usr/bin/env python3
"""Command line entry point for the financial data pipeline."""

from __future__ import annotations

import argparse
import sys

from pipeline.config import DEFAULT_ENV_FILE, ingestion_config_from_env
from pipeline.ingestion import BackoffTerminatedError, FinnhubRealtimeIngestion


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run financial analytics pipeline blocks.")
    parser.add_argument(
        "--run-pipeline",
        choices=("ingestion",),
        required=True,
        help="Pipeline block to run. Currently supported: ingestion.",
    )
    parser.add_argument(
        "--env-file",
        default=DEFAULT_ENV_FILE,
        help="Dotenv file containing FINNHUB_API_KEY and ingestion settings. Defaults to env.txt.",
    )
    return parser


def run_ingestion(args: argparse.Namespace) -> int:
    try:
        config = ingestion_config_from_env(args.env_file)
        FinnhubRealtimeIngestion(config).run()
    except (ValueError, RuntimeError, BackoffTerminatedError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.run_pipeline == "ingestion":
        return run_ingestion(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
