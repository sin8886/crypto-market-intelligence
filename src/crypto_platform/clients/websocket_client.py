"""Binance Spot Combined WebSocket client."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import websockets
from websockets.asyncio.client import ClientConnection

BASE_URL = "wss://data-stream.binance.vision:443"
SUPPORTED_SYMBOLS = {"BTCUSDT", "ETHUSDT"}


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
        base_url: str = BASE_URL,
        ping_interval: float = 20.0,
        ping_timeout: float = 60.0,
        close_timeout: float = 10.0,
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

        self._symbols = normalized_symbols
        self._base_url = base_url.rstrip("/")
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._close_timeout = close_timeout
        self._connection: ClientConnection | None = None

    @property
    def streams(self) -> tuple[str, ...]:
        """Return the configured stream names."""

        return tuple(
            stream
            for symbol in self._symbols
            for stream in (
                f"{symbol.lower()}@depth@100ms",
                f"{symbol.lower()}@trade",
            )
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

    async def close(self) -> None:
        """Close the WebSocket connection gracefully."""

        if self._connection is not None:
            connection = self._connection
            self._connection = None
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
        }.get(parts[1])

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