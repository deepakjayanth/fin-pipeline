from datetime import datetime, timedelta, timezone
from pathlib import Path

from pipeline.config import IngestionConfig
from pipeline.ingestion import FinnhubRealtimeIngestion


class MemoryTradeStore:
    def __init__(self) -> None:
        self.trades = []

    def append_trade(self, trade):
        self.trades.append(trade)
        return Path("memory/trades.jsonl")


class MemoryErrorStore:
    def append_error(self, error):
        return Path("memory/errors.jsonl")


def test_trade_messages_for_each_symbol_are_stored_independently():
    store = MemoryTradeStore()
    ingestion = FinnhubRealtimeIngestion(
        IngestionConfig(api_key="test", symbols=("AAPL", "MSFT", "AMZN")),
        store=store,
        error_store=MemoryErrorStore(),
    )

    ingestion._on_message(
        None,
        '{"type":"trade","data":['
        '{"s":"AAPL","p":210.1,"v":5,"t":1783944000000},'
        '{"s":"MSFT","p":386.95,"v":40,"t":1783944001000},'
        '{"s":"AMZN","p":190.2,"v":8,"t":1783944002000}'
        "]}",
    )

    assert [trade["symbol"] for trade in store.trades] == ["AAPL", "MSFT", "AMZN"]


def test_idle_symbol_warning_lists_subscribed_symbols_without_trades(capsys):
    ingestion = FinnhubRealtimeIngestion(
        IngestionConfig(
            api_key="test",
            symbols=("AAPL", "MSFT", "AMZN"),
            idle_symbol_warning_seconds=1,
        ),
        store=MemoryTradeStore(),
        error_store=MemoryErrorStore(),
    )
    ingestion._subscribed_at = datetime.now(timezone.utc) - timedelta(seconds=2)
    ingestion._last_trade_by_symbol["MSFT"] = datetime.now(timezone.utc)

    ingestion._warn_about_idle_symbols()

    output = capsys.readouterr().out
    assert "No trades received for AAPL, AMZN" in output
    assert "MSFT" not in output
