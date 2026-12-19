"""Kafka depth consumer that commits offsets only after book application."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition

from crypto_platform.clients.rest_client import DepthSnapshot
from crypto_platform.orderbook.book import OrderBook

SnapshotLoader = Callable[[str], Awaitable[DepthSnapshot]]


class OrderBookKafkaConsumer:
    """Apply Kafka depth events in partition order and preserve failed offsets."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        *,
        group_id: str = "orderbook-engine",
        snapshot_loader: SnapshotLoader,
        consumer_factory: Callable[..., Any] = AIOKafkaConsumer,
    ) -> None:
        if not group_id:
            raise ValueError("group_id must not be empty")
        self.snapshot_loader = snapshot_loader
        self.consumer = consumer_factory(
            "market.depth.raw",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
        )
        self.books: dict[str, OrderBook] = {}
        self.processed_count = 0

    async def start(self) -> None:
        await self.consumer.start()

    async def stop(self) -> None:
        await self.consumer.stop()

    async def process_message(self, message: Any) -> OrderBook:
        """Apply one record; commit its next offset only after success."""
        try:
            event = json.loads(message.value)
        except (TypeError, json.JSONDecodeError) as error:
            raise ValueError("Kafka depth record is not valid JSON") from error
        symbol = event.get("s") or event.get("symbol")
        if symbol not in {"BTCUSDT", "ETHUSDT"}:
            raise ValueError(f"unsupported depth symbol: {symbol}")
        book = self.books.get(symbol)
        if book is None or not book.is_synchronized:
            snapshot = await self.snapshot_loader(symbol)
            book = OrderBook(symbol)
            book.load_snapshot(snapshot)
            self.books[symbol] = book
        book.apply_update(event)
        await self.consumer.commit(
            {TopicPartition(message.topic, message.partition): message.offset + 1}
        )
        self.processed_count += 1
        return book

    async def run(self) -> None:
        """Consume sequentially; failures stop processing without offset advance."""
        async for message in self.consumer:
            await self.process_message(message)

    async def lag_by_partition(self) -> dict[TopicPartition, int]:
        """Return end offset minus current consumer position for assigned partitions."""
        result = {}
        for partition in self.consumer.assignment():
            end_offset = (await self.consumer.end_offsets([partition]))[partition]
            position = await self.consumer.position(partition)
            result[partition] = max(0, end_offset - position)
        return result
