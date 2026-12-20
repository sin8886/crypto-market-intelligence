"""Commit Kafka analytics offsets only after DWS and ADS writes succeed."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any, NamedTuple

try:
    from aiokafka import AIOKafkaConsumer, TopicPartition
except ImportError:  # Keep injected unit tests usable without the optional runtime installed.
    AIOKafkaConsumer = None

    class TopicPartition(NamedTuple):
        topic: str
        partition: int

from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import KafkaSourcePosition


class ClickHouseAnalyticsConsumer:
    """Consume Flink analytics topics and persist records to ClickHouse."""

    def __init__(
        self,
        *,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "clickhouse-analytics-v1",
        writer: ClickHouseAnalyticsWriter | None = None,
        consumer_factory: Callable[..., Any] | None = None,
    ) -> None:
        if consumer_factory is None:
            if AIOKafkaConsumer is None:
                raise RuntimeError("aiokafka is required to run the analytics consumer")
            consumer_factory = AIOKafkaConsumer
        self.writer = writer or ClickHouseAnalyticsWriter()
        self.consumer = consumer_factory(
            "market.trade.aggregate",
            "market.metrics",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
        )

    async def start(self) -> None:
        await self.consumer.start()

    async def stop(self) -> None:
        try:
            await self.consumer.stop()
        finally:
            self.writer.close()

    async def process_message(self, message: Any) -> None:
        # Flink serializes metric decimals as JSON numbers. Decimal parsing avoids
        # the precision loss caused by json.loads' default binary float parser.
        event = json.loads(message.value, parse_float=Decimal)
        source = KafkaSourcePosition(message.topic, message.partition, message.offset)
        if message.topic == "market.trade.aggregate":
            await asyncio.to_thread(self.writer.write_trade_aggregate, event, source)
        elif message.topic == "market.metrics":
            if event.get("metric_type") == "trusted_book_snapshot":
                await asyncio.to_thread(self.writer.write_book_metrics, event, source)
        else:
            raise ValueError(f"unsupported analytics topic: {message.topic}")
        tp = TopicPartition(message.topic, message.partition)
        await self.consumer.commit({tp: message.offset + 1})

    async def run(self) -> None:
        await self.start()
        try:
            async for message in self.consumer:
                await self.process_message(message)
        finally:
            await self.stop()
