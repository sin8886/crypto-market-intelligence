"""Reliable asynchronous Kafka producer for normalized market events."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from aiokafka import AIOKafkaProducer

TOPIC_BY_EVENT = {
    "depthUpdate": "market.depth.raw",
    "trade": "market.trade.raw",
    "bookTicker": "market.bookticker.raw",
    "kline": "market.kline.raw",
    "book.state": "market.book.state",
    "metrics": "market.metrics",
}


class MarketDataProducer:
    """Publish JSON events with symbol partition keys and idempotent delivery."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        *,
        producer_factory: Callable[..., Any] = AIOKafkaProducer,
        compression_type: str = "gzip",
        batch_size: int = 32_768,
        linger_ms: int = 10,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if compression_type not in {"gzip", "snappy", "lz4", "zstd", None}:
            raise ValueError("unsupported Kafka compression type")
        if batch_size <= 0 or linger_ms < 0:
            raise ValueError("batch_size must be positive and linger_ms nonnegative")
        self.bootstrap_servers = bootstrap_servers
        self.producer_factory = producer_factory
        self.compression_type = compression_type
        self.batch_size = batch_size
        self.linger_ms = linger_ms
        self._producer: Any | None = None

    @property
    def producer_config(self) -> dict[str, Any]:
        """Producer reliability and throughput settings."""
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "acks": "all",
            "enable_idempotence": True,
            "request_timeout_ms": 30_000,
            "retry_backoff_ms": 500,
            "compression_type": self.compression_type,
            "max_batch_size": self.batch_size,
            "linger_ms": self.linger_ms,
        }

    async def start(self) -> None:
        if self._producer is not None:
            raise RuntimeError("Kafka producer is already started")
        self._producer = self.producer_factory(**self.producer_config)
        await self._producer.start()

    async def send(self, event: dict[str, Any]) -> Any:
        if self._producer is None:
            raise RuntimeError("Kafka producer is not started")
        symbol = event.get("symbol") or event.get("s")
        event_type = event.get("event_type") or event.get("e")
        if not isinstance(symbol, str) or not symbol:
            raise ValueError("event must contain a symbol")
        try:
            topic = TOPIC_BY_EVENT[event_type]
        except KeyError as error:
            raise ValueError(f"unsupported Kafka event type: {event_type}") from error
        if event_type == "depthUpdate":
            topic = TOPIC_BY_EVENT["depthUpdate"]
        key = symbol.upper().encode("utf-8")
        value = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return await self._producer.send_and_wait(topic, value=value, key=key)

    async def close(self) -> None:
        if self._producer is not None:
            producer, self._producer = self._producer, None
            await producer.stop()

    async def __aenter__(self) -> MarketDataProducer:
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:
        await self.close()
