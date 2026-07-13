"""Storage primitives for long-running ingestion blocks."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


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
        trade_time = str(trade.get("trade_timestamp_utc") or datetime.now(timezone.utc).isoformat())
        trade_date = trade_time[:10]
        path = self.output_dir / f"date={trade_date}" / f"symbol={symbol}" / "trades.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as file_obj:
            file_obj.write(json.dumps(trade, sort_keys=True, default=str))
            file_obj.write("\n")
            file_obj.flush()
        return path
