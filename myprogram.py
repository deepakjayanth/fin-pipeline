#!/usr/bin/env python3
"""Command line entry point for the financial data pipeline.

The pipeline is intentionally organized as one Python program per runnable block.
This file currently implements the ingestion block backed by Finnhub.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - python-dotenv is optional
    load_dotenv = None


DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL")
FINANCIAL_STATEMENT_SOURCES = ("bs", "ic", "cf")
TOP_FINANCIAL_RATIOS = (
    "pe",
    "currentRatio",
    "netMargin",
    "roe",
    "roa",
    "totalDebtToEquity",
    "inventoryTurnover",
    "grossMargin",
    "eps",
)


@dataclass(frozen=True)
class IngestionConfig:
    """Runtime settings for the Finnhub ingestion block."""

    symbols: tuple[str, ...] = DEFAULT_SYMBOLS
    output_dir: Path = Path("data/raw/finnhub")
    years: int = 5
    frequency: str = "annual"
    env_file: str | None = None
    api_key: str | None = field(default=None, repr=False)


class FinnhubIngestionClient:
    """Fetches market and fundamentals data from Finnhub."""

    def __init__(self, api_key: str) -> None:
        try:
            import finnhub
        except ImportError as exc:  # pragma: no cover - exercised only when deps are missing
            raise SystemExit(
                "Missing dependency 'finnhub-python'. Install dependencies with "
                "`pip install -r requirements.txt`."
            ) from exc

        self._client = finnhub.Client(api_key=api_key)

    def fetch_company_profile(self, symbol: str) -> dict[str, Any]:
        return self._client.company_profile2(symbol=symbol) or {}

    def fetch_basic_financials(self, symbol: str, frequency: str) -> dict[str, Any]:
        return self._client.company_basic_financials(symbol, frequency) or {}

    def fetch_reported_financials(self, symbol: str, frequency: str) -> dict[str, Any]:
        return self._client.financials_reported(symbol=symbol, freq=frequency) or {}


class FinnhubResponseTransformer:
    """Normalizes Finnhub API responses into analytics-friendly records."""

    @staticmethod
    def latest_financial_ratios(basic_financials: dict[str, Any]) -> list[dict[str, Any]]:
        annual_series = basic_financials.get("series", {}).get("annual", {})
        records_by_ratio: dict[str, dict[str, Any]] = {}

        for ratio in TOP_FINANCIAL_RATIOS:
            values = annual_series.get(ratio, [])
            if not values:
                continue
            latest = max(values, key=lambda item: item.get("period", ""))
            records_by_ratio[ratio] = {
                "ratio": ratio,
                "period": latest.get("period"),
                "value": latest.get("v"),
            }

        return [records_by_ratio[ratio] for ratio in TOP_FINANCIAL_RATIOS if ratio in records_by_ratio]

    @staticmethod
    def financial_statement_rows(
        reported_financials: dict[str, Any], years: int
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for year_data in reported_financials.get("data", [])[:years]:
            year = year_data.get("year")
            report = year_data.get("report", {})
            for source in FINANCIAL_STATEMENT_SOURCES:
                for entry in report.get(source, []) or []:
                    rows.append(
                        {
                            "year": year,
                            "source": source,
                            "concept": entry.get("concept"),
                            "label": entry.get("label"),
                            "value": entry.get("value"),
                        }
                    )
        return rows


class JsonFileWriter:
    """Persists ingestion payloads as newline-delimited JSON and metadata JSON."""

    def __init__(self, output_dir: Path) -> None:
        self.output_dir = output_dir

    def write_jsonl(self, relative_path: str, records: Iterable[dict[str, Any]]) -> Path:
        path = self.output_dir / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as file_obj:
            for record in records:
                file_obj.write(json.dumps(record, sort_keys=True, default=str))
                file_obj.write("\n")
        return path

    def write_json(self, relative_path: str, payload: dict[str, Any]) -> Path:
        path = self.output_dir / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str), encoding="utf-8")
        return path


class IngestionPipeline:
    """Coordinates Finnhub extraction, normalization, and raw storage."""

    def __init__(self, config: IngestionConfig) -> None:
        if not config.api_key:
            raise ValueError("FINNHUB_API_KEY is required for the ingestion block.")
        self.config = config
        self.client = FinnhubIngestionClient(config.api_key)
        self.transformer = FinnhubResponseTransformer()
        self.writer = JsonFileWriter(config.output_dir)

    def run(self) -> list[Path]:
        run_started_at = datetime.now(timezone.utc).isoformat()
        written_paths: list[Path] = []
        manifest_symbols: list[dict[str, Any]] = []

        for symbol in self.config.symbols:
            symbol_key = symbol.upper()
            profile = self.client.fetch_company_profile(symbol_key)
            basic_financials = self.client.fetch_basic_financials(symbol_key, self.config.frequency)
            reported_financials = self.client.fetch_reported_financials(symbol_key, self.config.frequency)

            symbol_records = self._build_symbol_records(
                symbol=symbol_key,
                profile=profile,
                basic_financials=basic_financials,
                reported_financials=reported_financials,
                ingested_at=run_started_at,
            )

            for dataset_name, records in symbol_records.items():
                relative_path = f"{symbol_key}/{dataset_name}.jsonl"
                written_paths.append(self.writer.write_jsonl(relative_path, records))

            manifest_symbols.append(
                {
                    "symbol": symbol_key,
                    "profile_records": len(symbol_records["company_profile"]),
                    "ratio_records": len(symbol_records["financial_ratios"]),
                    "statement_records": len(symbol_records["financial_statements"]),
                }
            )

        manifest = {
            "source": "finnhub",
            "frequency": self.config.frequency,
            "years": self.config.years,
            "ingested_at": run_started_at,
            "symbols": manifest_symbols,
        }
        written_paths.append(self.writer.write_json("manifest.json", manifest))
        return written_paths

    def _build_symbol_records(
        self,
        symbol: str,
        profile: dict[str, Any],
        basic_financials: dict[str, Any],
        reported_financials: dict[str, Any],
        ingested_at: str,
    ) -> dict[str, list[dict[str, Any]]]:
        metadata = {"symbol": symbol, "source": "finnhub", "ingested_at": ingested_at}

        profile_record = {**metadata, **profile}
        ratios = [
            {**metadata, **record}
            for record in self.transformer.latest_financial_ratios(basic_financials)
        ]
        statements = [
            {**metadata, **record}
            for record in self.transformer.financial_statement_rows(reported_financials, self.config.years)
        ]

        return {
            "company_profile": [profile_record],
            "financial_ratios": ratios,
            "financial_statements": statements,
        }


def load_environment(env_file: str | None) -> None:
    if load_dotenv is None:
        return
    if env_file:
        load_dotenv(env_file)
    else:
        load_dotenv()


def parse_symbols(raw_symbols: str) -> tuple[str, ...]:
    symbols = tuple(symbol.strip().upper() for symbol in raw_symbols.split(",") if symbol.strip())
    if not symbols:
        raise argparse.ArgumentTypeError("At least one symbol is required.")
    return symbols


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run financial analytics pipeline blocks.")
    parser.add_argument(
        "--run-pipeline",
        choices=("ingestion",),
        required=True,
        help="Pipeline block to run. Currently supported: ingestion.",
    )
    parser.add_argument(
        "--symbols",
        type=parse_symbols,
        default=DEFAULT_SYMBOLS,
        help="Comma-separated stock symbols to ingest. Defaults to a small large-cap sample.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw/finnhub"),
        help="Directory where raw Finnhub JSON/JSONL files are written.",
    )
    parser.add_argument(
        "--years",
        type=int,
        default=5,
        help="Number of recent reported-financial years to ingest.",
    )
    parser.add_argument(
        "--frequency",
        choices=("annual", "quarterly"),
        default="annual",
        help="Finnhub financial statement frequency.",
    )
    parser.add_argument(
        "--env-file",
        help="Optional dotenv file containing FINNHUB_API_KEY.",
    )
    return parser


def run_ingestion(args: argparse.Namespace) -> int:
    load_environment(args.env_file)
    config = IngestionConfig(
        symbols=args.symbols,
        output_dir=args.output_dir,
        years=args.years,
        frequency=args.frequency,
        env_file=args.env_file,
        api_key=os.getenv("FINNHUB_API_KEY"),
    )
    try:
        written_paths = IngestionPipeline(config).run()
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print("Ingestion completed. Files written:")
    for path in written_paths:
        print(f"- {path}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.years < 1:
        parser.error("--years must be greater than or equal to 1")

    if args.run_pipeline == "ingestion":
        return run_ingestion(args)

    parser.error(f"Unsupported pipeline block: {args.run_pipeline}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
