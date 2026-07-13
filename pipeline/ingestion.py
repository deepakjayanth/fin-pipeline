"""Realtime Finnhub websocket ingestion block."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any

from typing import TYPE_CHECKING

from pipeline.config import IngestionConfig
from pipeline.storage import JsonlErrorStore, JsonlTradeStore

if TYPE_CHECKING:
    import websocket


class BackoffTerminatedError(RuntimeError):
    """Raised when a persistent websocket failure exceeds the retry budget."""


class ExponentialBackoff:
    """Track retry delays from an initial value up to a maximum."""

    def __init__(self, initial_seconds: int = 10, max_seconds: int = 300) -> None:
        self.initial_seconds = initial_seconds
        self.max_seconds = max_seconds
        self.current_seconds = initial_seconds
        self._max_delay_was_used = False

    def reset(self) -> None:
        self.current_seconds = self.initial_seconds
        self._max_delay_was_used = False

    def next_delay(self) -> int:
        if self.current_seconds >= self.max_seconds and self._max_delay_was_used:
            raise BackoffTerminatedError(
                "Persistent error exceeded the maximum backoff interval of "
                f"{self.max_seconds} seconds."
            )
        delay = self.current_seconds
        self._max_delay_was_used = delay >= self.max_seconds
        self.current_seconds = min(self.current_seconds * 2, self.max_seconds)
        return delay


def timestamp_from_ms(timestamp_ms: int) -> str:
    """Convert a Finnhub Unix-millisecond timestamp to UTC ISO-8601."""

    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat()


class FinnhubRealtimeIngestion:
    """Subscribe to Finnhub trades and persist normalized events."""

    def __init__(
        self,
        config: IngestionConfig,
        store: JsonlTradeStore | None = None,
        error_store: JsonlErrorStore | None = None,
    ) -> None:
        self.config = config
        self.store = store or JsonlTradeStore(config.output_dir)
        self.error_store = error_store or JsonlErrorStore(config.error_output_dir)
        self._received_messages = 0
        self._last_error: object | None = None
        self._last_trade_by_symbol: dict[str, datetime] = {}
        self._idle_warning_by_symbol: dict[str, datetime] = {}
        self._subscribed_at: datetime | None = None

    def run(self) -> None:
        """Run the websocket forever unless interrupted or failures persist."""

        try:
            import websocket
        except ImportError as exc:  # pragma: no cover - dependency guard
            raise RuntimeError(
                "Missing dependency 'websocket-client'. Install dependencies with "
                "`pip install -r requirements.txt`."
            ) from exc

        websocket_url = f"wss://ws.finnhub.io?token={self.config.api_key}"
        backoff = ExponentialBackoff(
            initial_seconds=self.config.initial_backoff_seconds,
            max_seconds=self.config.max_backoff_seconds,
        )

        while True:
            previous_messages = self._received_messages
            self._last_error = None
            self._subscribed_at = None
            ws = websocket.WebSocketApp(
                websocket_url,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
            )

            try:
                ws.run_forever(
                    ping_interval=self.config.ping_interval_seconds,
                    ping_timeout=self.config.ping_timeout_seconds,
                )
            except KeyboardInterrupt:
                print("\nStopping Finnhub stream.")
                ws.close()
                return
            except Exception as exc:  # pragma: no cover - depends on network failures
                self._last_error = exc
                self._persist_error(
                    "connection_exception",
                    "Unexpected connection error",
                    {"error": str(exc)},
                )
                print(f"Unexpected connection error: {exc}")

            if self._received_messages > previous_messages:
                backoff.reset()

            delay = backoff.next_delay()
            print(f"Reconnecting in {delay} seconds...")
            time.sleep(delay)

    def _on_open(self, ws: websocket.WebSocketApp) -> None:
        print("Connected to Finnhub.")
        self._subscribed_at = datetime.now(timezone.utc)
        for symbol in self.config.symbols:
            ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))
            print(f"Subscribed to {symbol}")
        print(
            "Waiting for provider trade messages. A symbol is stored only after "
            "Finnhub sends at least one trade for that symbol."
        )

    def _on_message(self, ws: websocket.WebSocketApp, message: str) -> None:
        self._received_messages += 1
        try:
            response: dict[str, Any] = json.loads(message)
        except json.JSONDecodeError:
            self._persist_error(
                "invalid_json",
                "Invalid JSON received",
                {"raw_message": message},
            )
            print(f"Invalid JSON received: {message}")
            return

        message_type = response.get("type")
        if message_type == "ping":
            self._warn_about_idle_symbols()
            return
        if message_type != "trade":
            path = self._persist_error(
                "server_message",
                "Non-trade message received from Finnhub",
                {"message": response},
            )
            print(f"Server message: {response} | Stored: {path}")
            self._warn_about_idle_symbols()
            return

        for raw_trade in response.get("data", []) or []:
            trade = self._normalize_trade(raw_trade)
            symbol = str(trade.get("symbol") or "UNKNOWN").upper()
            self._last_trade_by_symbol[symbol] = datetime.now(timezone.utc)
            path = self.store.append_trade(trade)
            print(
                f"{trade['trade_timestamp_utc']} | {trade['symbol']:<8} | "
                f"Price: {trade['price']} | Volume: {trade['volume']} | Stored: {path}"
            )
        self._warn_about_idle_symbols()

    def _warn_about_idle_symbols(self) -> None:
        """Print periodic reminders for subscribed symbols without received trades."""

        if self._subscribed_at is None:
            return

        now = datetime.now(timezone.utc)
        threshold_seconds = self.config.idle_symbol_warning_seconds
        idle_symbols: list[str] = []
        for symbol in self.config.symbols:
            last_trade_at = self._last_trade_by_symbol.get(symbol)
            last_activity_at = last_trade_at or self._subscribed_at
            idle_seconds = (now - last_activity_at).total_seconds()
            if idle_seconds < threshold_seconds:
                continue

            last_warning_at = self._idle_warning_by_symbol.get(symbol)
            if (
                last_warning_at is not None
                and (now - last_warning_at).total_seconds() < threshold_seconds
            ):
                continue

            self._idle_warning_by_symbol[symbol] = now
            idle_symbols.append(symbol)

        if idle_symbols:
            symbols = ", ".join(idle_symbols)
            print(
                f"No trades received for {symbols} in at least "
                f"{threshold_seconds} seconds. Subscription remains active; "
                "the provider has not sent trade events for those symbols yet."
            )

    def _on_error(self, ws: websocket.WebSocketApp, error: object) -> None:
        self._last_error = error
        path = self._persist_error(
            "websocket_error",
            "WebSocket error",
            {"error": str(error)},
        )
        print(f"WebSocket error: {error} | Stored: {path}")

    def _on_close(
        self,
        ws: websocket.WebSocketApp,
        close_status_code: int | None,
        close_message: str | None,
    ) -> None:
        path = self._persist_error(
            "connection_closed",
            "WebSocket connection closed",
            {"close_status_code": close_status_code, "close_message": close_message},
        )
        print(
            f"Connection closed. Code={close_status_code}, "
            f"message={close_message} | Stored: {path}"
        )

    def _persist_error(
        self, event_type: str, message: str, details: dict[str, Any]
    ) -> str:
        error_record = {
            "source": "finnhub",
            "event_type": event_type,
            "message": message,
            "details": details,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        return str(self.error_store.append_error(error_record))

    @staticmethod
    def _normalize_trade(raw_trade: dict[str, Any]) -> dict[str, Any]:
        timestamp_ms = raw_trade.get("t")
        trade_timestamp_utc = (
            timestamp_from_ms(timestamp_ms)
            if isinstance(timestamp_ms, int)
            else datetime.now(timezone.utc).isoformat()
        )
        return {
            "source": "finnhub",
            "symbol": raw_trade.get("s"),
            "price": raw_trade.get("p"),
            "volume": raw_trade.get("v", 0),
            "conditions": raw_trade.get("c", []),
            "finnhub_timestamp_ms": timestamp_ms,
            "trade_timestamp_utc": trade_timestamp_utc,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        }
