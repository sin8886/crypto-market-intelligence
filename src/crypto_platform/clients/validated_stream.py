"""Kafka source/sink wiring for typed validation and quarantine routing."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from crypto_platform.processing.stream_validation import (
    quarantine_record,
    validate_market_message,
)


class ValidatedKafkaStream:
    """Route valid source records to DWD and invalid records to quarantine."""

    SOURCE_TOPICS = ("market.depth.raw", "market.trade.raw")
    VALID_TOPIC = "market.events.valid"
    QUARANTINE_TOPIC = "market.quarantine.raw"

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        *,
        group_id: str = "market-schema-validation",
        consumer_factory: Callable[..., Any] = AIOKafkaConsumer,
        producer_factory: Callable[..., Any] = AIOKafkaProducer,
    ) -> None:
        self.consumer = consumer_factory(
            *self.SOURCE_TOPICS,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
        )
        self.producer = producer_factory(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            enable_idempotence=True,
            compression_type="gzip",
        )
        self.valid_count = 0
        self.quarantine_count = 0

    async def start(self) -> None:
        await self.consumer.start()
        await self.producer.start()

    async def stop(self) -> None:
        try:
            await self.producer.stop()
        finally:
            await self.consumer.stop()

    async def process_message(self, message: Any) -> str:
        try:
            normalized = validate_market_message(
                message.value, received_at=datetime.now(UTC)
            )
            destination = self.VALID_TOPIC
            value = json.dumps(normalized, separators=(",", ":")).encode("utf-8")
            self.valid_count += 1
        except ValueError as error:
            record = quarantine_record(
                message.value,
                error,
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
            )
            destination = self.QUARANTINE_TOPIC
            value = json.dumps(record, separators=(",", ":")).encode("utf-8")
            self.quarantine_count += 1

        key = getattr(message, "key", None)
        if key is None:
            try:
                event = json.loads(message.value)
                key = str(event.get("s", "unknown")).upper().encode()
            except (json.JSONDecodeError, AttributeError, TypeError):
                key = b"unknown"
        await self.producer.send_and_wait(destination, value=value, key=key)
        await self.consumer.commit(
            {TopicPartition(message.topic, message.partition): message.offset + 1}
        )
        return destination

    async def run(self) -> None:
        async for message in self.consumer:
            await self.process_message(message)
