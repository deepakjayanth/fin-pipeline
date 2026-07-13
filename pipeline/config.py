"""Configuration helpers for pipeline blocks."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional dependency error handled at runtime
    load_dotenv = None

DEFAULT_ENV_FILE = "env.txt"
DEFAULT_SYMBOLS = ("AAPL", "MSFT", "AMZN")


@dataclass(frozen=True)
class IngestionConfig:
    """Runtime settings for the Finnhub websocket ingestion block."""

    api_key: str
    symbols: tuple[str, ...] = DEFAULT_SYMBOLS
    output_dir: Path = Path("data/raw/finnhub/trades")
    error_output_dir: Path = Path("data/raw/finnhub/errors")
    env_file: str = DEFAULT_ENV_FILE
    ping_interval_seconds: int = 30
    ping_timeout_seconds: int = 10
    initial_backoff_seconds: int = 10
    max_backoff_seconds: int = 300
    idle_symbol_warning_seconds: int = 60


def load_environment(env_file: str = DEFAULT_ENV_FILE) -> None:
    """Load environment variables from env.txt when python-dotenv is installed."""

    if load_dotenv is None:
        return
    load_dotenv(env_file)


def parse_symbols(raw_symbols: str) -> tuple[str, ...]:
    """Parse a comma-separated symbol list into normalized ticker symbols."""

    symbols = tuple(
        symbol.strip().upper() for symbol in raw_symbols.split(",") if symbol.strip()
    )
    if not symbols:
        raise ValueError("At least one symbol is required.")
    return symbols


def int_from_env(name: str, default: int) -> int:
    """Read a positive integer setting from the environment."""

    raw_value = os.getenv(name)
    if raw_value is None or raw_value == "":
        return default
    value = int(raw_value)
    if value < 1:
        raise ValueError(f"{name} must be greater than or equal to 1.")
    return value


def ingestion_config_from_env(env_file: str = DEFAULT_ENV_FILE) -> IngestionConfig:
    """Build websocket ingestion configuration from externalized env.txt values."""

    load_environment(env_file)
    api_key = os.getenv("FINNHUB_API_KEY")
    if not api_key:
        raise ValueError(
            "FINNHUB_API_KEY is required in env.txt or the process environment."
        )

    return IngestionConfig(
        api_key=api_key,
        symbols=parse_symbols(os.getenv("FINNHUB_SYMBOLS", ",".join(DEFAULT_SYMBOLS))),
        output_dir=Path(os.getenv("FINNHUB_OUTPUT_DIR", "data/raw/finnhub/trades")),
        error_output_dir=Path(
            os.getenv("FINNHUB_ERROR_OUTPUT_DIR", "data/raw/finnhub/errors")
        ),
        env_file=env_file,
        ping_interval_seconds=int_from_env("FINNHUB_PING_INTERVAL_SECONDS", 30),
        ping_timeout_seconds=int_from_env("FINNHUB_PING_TIMEOUT_SECONDS", 10),
        initial_backoff_seconds=int_from_env("FINNHUB_INITIAL_BACKOFF_SECONDS", 10),
        max_backoff_seconds=int_from_env("FINNHUB_MAX_BACKOFF_SECONDS", 300),
        idle_symbol_warning_seconds=int_from_env(
            "FINNHUB_IDLE_SYMBOL_WARNING_SECONDS", 60
        ),
    )
