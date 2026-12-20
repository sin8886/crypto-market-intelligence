"""Kafka consumer that durably archives batches before committing offsets."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple

from crypto_platform.storage.raw_archive import RawArchiveWriter


class _TopicPartition(NamedTuple):
    topic: str
    partition: int


class KafkaArchiveConsumer:
    def __init__(
        self,
        raw_root: str | Path,
        dwd_root: str | Path,
        *,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "raw-archive",
        batch_size: int = 500,
        flush_interval_seconds: float = 5.0,
        consumer_factory: Callable[..., Any] | None = None,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        self.raw_root = Path(raw_root)
        self.dwd_root = Path(dwd_root)
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        if consumer_factory is None:
            from aiokafka import AIOKafkaConsumer, TopicPartition

            consumer_factory = AIOKafkaConsumer
            self._topic_partition_factory = TopicPartition
        else:
            self._topic_partition_factory = _TopicPartition
        self.consumer = consumer_factory(
            "market.depth.raw",
            "market.trade.raw",
            "market.bookticker.raw",
            "market.kline.raw",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
        )
        self._writers: dict[tuple[str, str, str], RawArchiveWriter] = {}
        self._pending: dict[TopicPartition, int] = {}
        self.disk_bytes = 0

    async def start(self) -> None:
        await self.consumer.start()

    async def stop(self) -> None:
        try:
            await self.flush()
        finally:
            await self.consumer.stop()

    async def process_message(self, message: Any) -> None:
        raw_payload = message.value.decode("utf-8", errors="replace")
        try:
            event = json.loads(raw_payload)
        except (json.JSONDecodeError, TypeError):
            event = None
        if isinstance(event, dict):
            symbol = str(event.get("s") or event.get("symbol") or "UNKNOWN").upper()
            event_type = str(event.get("e") or event.get("event_type") or "invalid_raw")
        else:
            symbol = "UNKNOWN"
            event_type = "invalid_raw"
        received_at = datetime.now(UTC).isoformat()
        key = (received_at[:10], symbol, event_type)
        writer = self._writers.get(key)
        if writer is None:
            writer = RawArchiveWriter(
                self.raw_root, max_records=self.batch_size, max_bytes=64 * 1024 * 1024
            )
            self._writers[key] = writer
        record = {
            "exchange": "binance",
            "market_type": "spot",
            "symbol": symbol,
            "event_type": event_type,
            "received_at": received_at,
            "raw_payload": raw_payload,
            "kafka_topic": message.topic,
            "kafka_partition": message.partition,
            "kafka_offset": message.offset,
        }
        archive = writer.write(record)
        tp = self._topic_partition_factory(message.topic, message.partition)
        self._pending[tp] = max(self._pending.get(tp, 0), message.offset + 1)
        if archive is not None:
            self._after_archive(archive)
            await self._commit_offsets()

    def _after_archive(self, archive: Path) -> None:
        self.disk_bytes += archive.stat().st_size
        from crypto_platform.processing.raw_to_dwd import process_raw_file

        process_raw_file(archive, self.dwd_root)

    async def flush(self) -> None:
        for writer in self._writers.values():
            archive = writer.commit()
            if archive is not None:
                self._after_archive(archive)
        await self._commit_offsets()

    async def _commit_offsets(self) -> None:
        if self._pending:
            await self.consumer.commit(dict(self._pending))
            self._pending.clear()

    async def run(self) -> None:
        stop_flush = asyncio.Event()

        async def flush_periodically() -> None:
            while not stop_flush.is_set():
                try:
                    await asyncio.wait_for(
                        stop_flush.wait(), timeout=self.flush_interval_seconds
                    )
                except TimeoutError:
                    await self.flush()

        flush_task = asyncio.create_task(flush_periodically())
        try:
            async for message in self.consumer:
                await self.process_message(message)
        finally:
            stop_flush.set()
            flush_task.cancel()
            await asyncio.gather(flush_task, return_exceptions=True)

    def disk_usage_bytes(self) -> int:
        return sum(path.stat().st_size for path in self.raw_root.rglob("*") if path.is_file())

    @staticmethod
    def reconcile_manifest(manifest: str | Path) -> dict[str, Any]:
        """Report archived Kafka offset ranges for comparison with consumer offsets."""
        entries = [
            json.loads(line)
            for line in Path(manifest).read_text(encoding="utf-8").splitlines()
            if line
        ]
        offsets: dict[str, list[int]] = {}
        for entry in entries:
            for item in entry.get("kafka_offsets", []):
                key = f"{item['topic']}:{item['partition']}"
                offsets.setdefault(key, []).extend(
                    range(item["first_offset"], item["last_offset"] + 1)
                )
        return {
            key: {"first": min(values), "last": max(values), "count": len(set(values))}
            for key, values in offsets.items()
        }
