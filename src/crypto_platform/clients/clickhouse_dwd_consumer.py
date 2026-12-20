"""Persist validated Binance RAW trade and depth events as ClickHouse DWD."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, NamedTuple

try:
    from aiokafka import AIOKafkaConsumer, TopicPartition
except ImportError:  # Keep parsing and injected consumer use available without aiokafka.
    AIOKafkaConsumer = None

    class TopicPartition(NamedTuple):
        topic: str
        partition: int

from crypto_platform.schemas.market_data import depth_update_from_raw, trade_from_raw
from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import ClickHouseDwdWriter, KafkaSourcePosition


class ClickHouseDwdConsumer:
    """Write DWD rows before committing their source Kafka offsets."""

    def __init__(
        self,
        *,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "clickhouse-dwd-v1",
        writer: ClickHouseDwdWriter | None = None,
        audit_writer: ClickHouseAnalyticsWriter | None = None,
        consumer_factory: Callable[..., Any] | None = None,
    ) -> None:
        if consumer_factory is None:
            if AIOKafkaConsumer is None:
                raise RuntimeError("aiokafka is required to run the DWD consumer")
            consumer_factory = AIOKafkaConsumer
        self.writer = writer or ClickHouseDwdWriter()
        self.audit_writer = audit_writer or ClickHouseAnalyticsWriter()
        self.consumer = consumer_factory(
            "market.trade.raw",
            "market.depth.raw",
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
            try:
                self.writer.close()
            finally:
                self.audit_writer.close()

    async def process_message(self, message: Any) -> None:
        source = KafkaSourcePosition(message.topic, message.partition, message.offset)
        raw_payload = message.value.decode("utf-8", errors="replace")
        event: Any = None
        try:
            event = json.loads(raw_payload)
            if not isinstance(event, dict):
                raise ValueError("RAW market event must be a JSON object")
            received_at = datetime.now(UTC)
            symbol = str(event.get("s") or event.get("symbol") or "").upper()
            if message.topic == "market.trade.raw":
                trade = trade_from_raw(symbol, event, received_at)
                await asyncio.to_thread(self.writer.insert_trades, [(trade, source)])
            elif message.topic == "market.depth.raw":
                update = depth_update_from_raw(symbol, event, received_at)
                await asyncio.to_thread(self.writer.insert_depth_updates, [(update, source)])
            else:
                raise ValueError(f"unsupported DWD source topic: {message.topic}")
        except (json.JSONDecodeError, ValueError, TypeError, KeyError) as error:
            symbol = event.get("s", "") if isinstance(event, dict) else ""
            await asyncio.to_thread(
                self.audit_writer.record_quality_issue,
                source,
                issue_code="INVALID_DWD_EVENT",
                detail=str(error),
                raw_payload=raw_payload,
                symbol=symbol,
            )

        tp = TopicPartition(message.topic, message.partition)
        await self.consumer.commit({tp: message.offset + 1})

    async def run(self) -> None:
        await self.start()
        try:
            async for message in self.consumer:
                await self.process_message(message)
        finally:
            await self.stop()
