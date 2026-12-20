"""Binance Spot Combined WebSocket client."""

import asyncio
import json
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import websockets
from websockets.asyncio.client import ClientConnection

BASE_URL = "wss://data-stream.binance.vision:443"
SUPPORTED_SYMBOLS = {"BTCUSDT", "ETHUSDT"}
ROTATE_AFTER_SECONDS = 23 * 60 * 60


def classify_connection_error(error: BaseException) -> str:
    """Return a stable category suitable for structured logs/metrics."""
    if isinstance(error, websockets.ConnectionClosed):
        return "connection_closed"
    if isinstance(error, (TimeoutError, asyncio.TimeoutError)):
        return "timeout"
    if isinstance(error, OSError):
        return "network_error"
    if isinstance(error, ValueError):
        return "invalid_message"
    return "unexpected_error"


@dataclass(frozen=True, slots=True)
class MarketStreamMessage:
    """Parsed Binance Combined Stream message."""

    stream: str
    event_type: str
    symbol: str
    data: dict[str, Any]
    raw_payload: str


class BinanceWebSocketClient:
    """Asynchronous client for Binance Spot market streams."""

    def __init__(
        self,
        symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT"),
        stream_types: tuple[str, ...] = ("depth@100ms", "trade"),
        base_url: str = BASE_URL,
        ping_interval: float = 20.0,
        ping_timeout: float = 60.0,
        close_timeout: float = 10.0,
        reconnect_min_delay: float = 1.0,
        reconnect_max_delay: float = 60.0,
        rotation_interval: float = ROTATE_AFTER_SECONDS,
    ) -> None:
        normalized_symbols = tuple(symbol.upper() for symbol in symbols)

        if not normalized_symbols:
            raise ValueError("At least one symbol must be provided")

        if len(set(normalized_symbols)) != len(normalized_symbols):
            raise ValueError("Duplicate symbols are not allowed")

        unsupported = set(normalized_symbols) - SUPPORTED_SYMBOLS
        if unsupported:
            raise ValueError(
                f"Unsupported symbols: {sorted(unsupported)}"
            )
        supported_stream_types = {"depth@100ms", "trade", "bookTicker", "kline_1m"}
        if not stream_types or set(stream_types) - supported_stream_types:
            raise ValueError(f"stream_types must be selected from {sorted(supported_stream_types)}")

        self._symbols = normalized_symbols
        self._stream_types = tuple(stream_types)
        self._base_url = base_url.rstrip("/")
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._close_timeout = close_timeout
        if reconnect_min_delay <= 0 or reconnect_max_delay < reconnect_min_delay:
            raise ValueError("Reconnect delays must be positive and max >= min")
        if rotation_interval <= 0:
            raise ValueError("rotation_interval must be positive")
        self._reconnect_min_delay = reconnect_min_delay
        self._reconnect_max_delay = reconnect_max_delay
        self._rotation_interval = rotation_interval
        self._connection: ClientConnection | None = None
        self._connected_at: datetime | None = None
        self._closed = False
        self.last_error_category: str | None = None

    @property
    def streams(self) -> tuple[str, ...]:
        """Return the configured stream names."""

        return tuple(
            stream
            for symbol in self._symbols
            for stream in (f"{symbol.lower()}@{stream_type}" for stream_type in self._stream_types)
        )

    @property
    def url(self) -> str:
        """Build the Binance Combined Stream URL."""

        stream_path = "/".join(self.streams)
        return f"{self._base_url}/stream?streams={stream_path}"

    async def connect(self) -> None:
        """Open the WebSocket connection."""

        if self._connection is not None:
            raise RuntimeError("WebSocket client is already connected")

        self._connection = await websockets.connect(
            self.url,
            ping_interval=self._ping_interval,
            ping_timeout=self._ping_timeout,
            close_timeout=self._close_timeout,
        )
        self._connected_at = datetime.now(UTC)
        self._closed = False

    async def close(self) -> None:
        """Close the WebSocket connection gracefully."""

        if self._connection is not None:
            connection = self._connection
            self._connection = None
            self._connected_at = None
            self._closed = True
            await connection.close()

    async def __aenter__(self) -> "BinanceWebSocketClient":
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        await self.close()

    async def receive(self) -> MarketStreamMessage:
        """Receive and parse one Combined Stream message."""

        if self._connection is None:
            raise RuntimeError("WebSocket client is not connected")

        raw_payload = await self._connection.recv()
        return self.parse_message(raw_payload)

    async def __aiter__(self) -> AsyncIterator[MarketStreamMessage]:
        while self._connection is not None:
            try:
                yield await self.receive()
            except websockets.ConnectionClosed:
                break

    async def iter_forever(self) -> AsyncIterator[MarketStreamMessage]:
        """Yield messages across disconnects, backing off and rotating connections.

        Consumers that process depth updates should resynchronize their book
        after this iterator reconnects, since messages may have been missed.
        """
        failures = 0
        while not self._closed:
            try:
                if self._connection is None:
                    await self.connect()
                    failures = 0
                age = (
                    (datetime.now(UTC) - self._connected_at).total_seconds()
                    if self._connected_at is not None
                    else 0
                )
                until_rotation = max(0.001, self._rotation_interval - age)
                try:
                    message = await asyncio.wait_for(
                        self.receive(), timeout=until_rotation
                    )
                    yield message
                except TimeoutError:
                    # Rotation deadline reached even if the stream was idle.
                    await self.close()
                    self._closed = False
                    failures = 0
            except asyncio.CancelledError:
                await self.close()
                raise
            except Exception as error:
                if self._closed:
                    break
                self.last_error_category = classify_connection_error(error)
                await self.close()
                self._closed = False
                ceiling = min(
                    self._reconnect_max_delay,
                    self._reconnect_min_delay * (2 ** min(failures, 16)),
                )
                await asyncio.sleep(random.uniform(ceiling / 2, ceiling))
                failures += 1

    @staticmethod
    def parse_message(raw_payload: str | bytes) -> MarketStreamMessage:
        """Validate and parse a Combined Stream message."""

        if isinstance(raw_payload, bytes):
            raw_payload = raw_payload.decode("utf-8")

        try:
            payload = json.loads(raw_payload)
        except json.JSONDecodeError as exc:
            raise ValueError("Invalid WebSocket JSON message") from exc

        if not isinstance(payload, dict):
            raise ValueError("Combined Stream message must be a JSON object")

        stream = payload.get("stream")
        data = payload.get("data")

        if not isinstance(stream, str):
            raise ValueError("Missing or invalid stream name")

        if not isinstance(data, dict):
            raise ValueError("Missing or invalid stream data")

        parts = stream.split("@")
        if len(parts) < 2:
            raise ValueError(f"Invalid stream name: {stream}")

        symbol = parts[0].upper()
        if symbol not in SUPPORTED_SYMBOLS:
            raise ValueError(f"Unsupported stream symbol: {symbol}")

        event_type = data.get("e")
        expected_event_type = {
            "depth": "depthUpdate",
            "trade": "trade",
            "bookticker": "bookTicker",
            "kline_1m": "kline",
        }.get(parts[1].lower())

        if expected_event_type is None or event_type != expected_event_type:
            raise ValueError(
                f"Unexpected event type for stream {stream}: {event_type}"
            )

        if data.get("s") != symbol:
            raise ValueError(
                f"Stream symbol mismatch: stream={symbol}, data={data.get('s')}"
            )

        return MarketStreamMessage(
            stream=stream,
            event_type=event_type,
            symbol=symbol,
            data=data,
            raw_payload=raw_payload,
        )
