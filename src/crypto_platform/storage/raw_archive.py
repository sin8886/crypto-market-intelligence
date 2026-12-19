"""Partitioned, compressed raw JSONL archives with atomic manifests."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class RawArchiveWriter:
    """Write bounded gzip JSONL segments and publish only verified commits.

    Each segment is first written as a temporary JSONL file, compressed to a
    temporary gzip file, then atomically renamed. A manifest entry is appended
    only after the archive is finalized and its checksum is known.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        max_records: int = 10_000,
        max_bytes: int = 64 * 1024 * 1024,
    ) -> None:
        if max_records <= 0 or max_bytes <= 0:
            raise ValueError("max_records and max_bytes must be positive")
        self.root = Path(root)
        self.max_records = max_records
        self.max_bytes = max_bytes
        self._partition: Path | None = None
        self._records: list[bytes] = []
        self._size = 0
        self._closed = False
        self._offsets: dict[tuple[str, int], list[int]] = {}

    def write(self, record: dict[str, Any]) -> Path | None:
        if self._closed:
            raise RuntimeError("archive writer is closed")
        partition = self._partition_for(record)
        if self._partition is not None and partition != self._partition:
            self.commit()
        self._partition = partition
        serialized = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        line = (serialized + "\n").encode("utf-8")
        if self._records and self._size + len(line) > self.max_bytes:
            self.commit()
            self._partition = partition
        self._records.append(line)
        self._size += len(line)
        topic = record.get("kafka_topic")
        partition_id = record.get("kafka_partition")
        offset = record.get("kafka_offset")
        if isinstance(topic, str) and isinstance(partition_id, int) and isinstance(offset, int):
            self._offsets.setdefault((topic, partition_id), []).append(offset)
        if len(self._records) >= self.max_records or self._size >= self.max_bytes:
            return self.commit()
        return None

    def commit(self) -> Path | None:
        if not self._records or self._partition is None:
            return None
        partition = self._partition
        partition.mkdir(parents=True, exist_ok=True)
        stem = f"segment-{datetime.now(UTC):%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex[:8]}"
        partial = partition / f".{stem}.jsonl.partial"
        compressed_partial = partition / f".{stem}.jsonl.gz.partial"
        target = partition / f"{stem}.jsonl.gz"
        payload = b"".join(self._records)
        try:
            with partial.open("xb") as raw:
                raw.write(payload)
                raw.flush()
                os.fsync(raw.fileno())
            with partial.open("rb") as source, gzip.open(compressed_partial, "wb") as zipped:
                while chunk := source.read(1024 * 1024):
                    zipped.write(chunk)
            digest = hashlib.sha256(compressed_partial.read_bytes()).hexdigest()
            compressed_partial.replace(target)
            partial.unlink()
            manifest_entry = {
                "file": target.name,
                "sha256": digest,
                "records": len(self._records),
                "compressed_bytes": target.stat().st_size,
                "uncompressed_bytes": len(payload),
                "kafka_offsets": [
                    {
                        "topic": topic,
                        "partition": partition_id,
                        "first_offset": min(offsets),
                        "last_offset": max(offsets),
                    }
                    for (topic, partition_id), offsets in sorted(self._offsets.items())
                ],
                "committed_at": datetime.now(UTC).isoformat(),
            }
            manifest = partition / "manifest.jsonl"
            with manifest.open("a", encoding="utf-8", newline="\n") as output:
                output.write(json.dumps(manifest_entry, separators=(",", ":")) + "\n")
                output.flush()
                os.fsync(output.fileno())
        except BaseException:
            # Partial files are deliberately not discoverable as committed data.
            raise
        self._records.clear()
        self._size = 0
        self._offsets.clear()
        self._partition = None
        return target

    def close(self) -> Path | None:
        if self._closed:
            return None
        result = self.commit()
        self._closed = True
        return result

    def _partition_for(self, record: dict[str, Any]) -> Path:
        symbol = record.get("symbol")
        event_type = record.get("event_type")
        received_at = record.get("received_at")
        if not isinstance(symbol, str) or not isinstance(event_type, str):
            raise ValueError("record requires string symbol and event_type")
        try:
            timestamp = datetime.fromisoformat(received_at.replace("Z", "+00:00"))
        except (AttributeError, TypeError, ValueError) as error:
            raise ValueError("record requires an ISO-8601 received_at timestamp") from error
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("received_at must include a timezone")
        timestamp = timestamp.astimezone(UTC)
        return (
            self.root
            / f"date={timestamp:%Y-%m-%d}"
            / f"symbol={symbol}"
            / f"event_type={event_type}"
        )
