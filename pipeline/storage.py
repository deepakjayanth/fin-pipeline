"""Storage primitives for long-running ingestion blocks."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""

    return datetime.now(timezone.utc).isoformat()


class JsonlTradeStore:
    """Append Finnhub trades as partitioned JSON Lines files.

    JSONL is used for the long-running websocket process because each event can be
    appended durably without rewriting existing data. Files are partitioned by UTC
    trade date and symbol so downstream jobs can process bounded slices.
    """

    def __init__(self, output_dir: Path) -> None:
        self.output_dir = output_dir

    def append_trade(self, trade: dict[str, Any]) -> Path:
        """Append one normalized trade record and return its file path."""

        symbol = str(trade.get("symbol") or "UNKNOWN").upper()
        trade_time = str(trade.get("trade_timestamp_utc") or utc_now_iso())
        trade_date = trade_time[:10]
        path = self.output_dir / f"date={trade_date}" / f"symbol={symbol}" / "trades.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        append_jsonl(path, trade)
        return path


class JsonlErrorStore:
    """Append ingestion errors and provider messages as partitioned JSON Lines files."""

    def __init__(self, output_dir: Path) -> None:
        self.output_dir = output_dir

    def append_error(self, error: dict[str, Any]) -> Path:
        """Append one normalized error record and return its file path."""

        observed_at = str(error.get("observed_at_utc") or utc_now_iso())
        error_date = observed_at[:10]
        event_type = str(error.get("event_type") or "unknown").lower().replace(" ", "_")
        path = (
            self.output_dir
            / f"date={error_date}"
            / f"event_type={event_type}"
            / "errors.jsonl"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        append_jsonl(path, error)
        return path


def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    """Append one JSON-serializable record to a JSON Lines file."""

    with path.open("a", encoding="utf-8") as file_obj:
        file_obj.write(json.dumps(record, sort_keys=True, default=str))
        file_obj.write("\n")
        file_obj.flush()
