"""Kafka consumer that durably archives batches before committing offsets."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition

from crypto_platform.processing.raw_to_dwd import process_raw_file
from crypto_platform.storage.raw_archive import RawArchiveWriter


class KafkaArchiveConsumer:
    def __init__(
        self,
        raw_root: str | Path,
        dwd_root: str | Path,
        *,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "raw-archive",
        batch_size: int = 500,
        consumer_factory: Callable[..., Any] = AIOKafkaConsumer,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.raw_root = Path(raw_root)
        self.dwd_root = Path(dwd_root)
        self.batch_size = batch_size
        self.consumer = consumer_factory(
            "market.depth.raw", "market.trade.raw", "market.bookticker.raw",
            "market.kline.raw", bootstrap_servers=bootstrap_servers,
            group_id=group_id, enable_auto_commit=False, auto_offset_reset="earliest",
            isolation_level="read_committed",
        )
        self._writers: dict[tuple[str, str, str], RawArchiveWriter] = {}
        self._pending: dict[TopicPartition, int] = {}
        self.disk_bytes = 0

    async def start(self) -> None:
        await self.consumer.start()

    async def stop(self) -> None:
        await self.flush()
        await self.consumer.stop()

    async def process_message(self, message: Any) -> None:
        event = json.loads(message.value)
        symbol = str(event.get("s") or event.get("symbol", "")).upper()
        event_type = str(event.get("e") or event.get("event_type", ""))
        received_at = datetime.now(UTC).isoformat()
        key = (received_at[:10], symbol, event_type)
        writer = self._writers.get(key)
        if writer is None:
            writer = RawArchiveWriter(
                self.raw_root, max_records=self.batch_size, max_bytes=64 * 1024 * 1024
            )
            self._writers[key] = writer
        record = {
            "exchange": "binance", "market_type": "spot", "symbol": symbol,
            "event_type": event_type, "received_at": received_at,
            "raw_payload": message.value.decode("utf-8"),
            "kafka_topic": message.topic, "kafka_partition": message.partition,
            "kafka_offset": message.offset,
        }
        archive = writer.write(record)
        tp = TopicPartition(message.topic, message.partition)
        self._pending[tp] = max(self._pending.get(tp, 0), message.offset + 1)
        if archive is not None:
            self._after_archive(archive)
            await self._commit_offsets()

    def _after_archive(self, archive: Path) -> None:
        self.disk_bytes += archive.stat().st_size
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
        async for message in self.consumer:
            await self.process_message(message)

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
