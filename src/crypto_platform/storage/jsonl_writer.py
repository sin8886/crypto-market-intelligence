"""Bounded asynchronous queue and batched JSONL writer for raw events."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any


class BoundedJsonlWriter:
    """Apply producer backpressure and persist records in bounded batches.

    Queue-full policy is blocking backpressure: ``put`` waits until capacity is
    available. On disk errors, the writer task fails and future puts surface
    that failure instead of silently dropping records.
    """

    _STOP = object()

    def __init__(
        self,
        path: str | Path,
        *,
        queue_capacity: int = 10_000,
        batch_size: int = 500,
        flush_interval: float = 1.0,
    ) -> None:
        if queue_capacity <= 0 or batch_size <= 0 or flush_interval <= 0:
            raise ValueError("queue_capacity, batch_size and flush_interval must be positive")
        self.path = Path(path)
        self.queue: asyncio.Queue[Mapping[str, Any] | object] = asyncio.Queue(
            maxsize=queue_capacity
        )
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.records_written = 0
        self.bytes_written = 0
        self._task: asyncio.Task[None] | None = None
        self._error: BaseException | None = None
        self._stopping = False

    @property
    def queue_size(self) -> int:
        return self.queue.qsize()

    @property
    def queue_capacity(self) -> int:
        return self.queue.maxsize

    @property
    def queue_watermark(self) -> float:
        return self.queue.qsize() / self.queue.maxsize

    def start(self) -> asyncio.Task[None]:
        if self._task is not None:
            raise RuntimeError("writer has already been started")
        self._task = asyncio.create_task(self._run(), name="jsonl-writer")
        return self._task

    async def put(self, record: Mapping[str, Any]) -> None:
        if self._task is None:
            raise RuntimeError("start the writer before enqueueing records")
        if self._stopping:
            raise RuntimeError("writer is shutting down")
        if self._error is not None:
            raise RuntimeError("JSONL writer failed") from self._error
        # asyncio.Queue.put blocks at capacity, propagating backpressure.
        await self.queue.put(record)

    async def close(self) -> None:
        if self._task is None:
            return
        self._stopping = True
        await self.queue.put(self._STOP)
        await self._task

    async def _run(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        batch: list[str] = []
        try:
            with self.path.open("a", encoding="utf-8", newline="\n") as output:
                while True:
                    try:
                        item = await asyncio.wait_for(
                            self.queue.get(), timeout=self.flush_interval
                        )
                    except TimeoutError:
                        item = None
                    if item is self._STOP:
                        self.queue.task_done()
                        break
                    if item is not None:
                        batch.append(json.dumps(item, ensure_ascii=False, separators=(",", ":")))
                        self.queue.task_done()
                    if len(batch) >= self.batch_size or (item is None and batch):
                        self._flush(output, batch)
                if batch:
                    self._flush(output, batch)
                output.flush()
        except BaseException as error:
            self._error = error
            raise

    def _flush(self, output: Any, batch: list[str]) -> None:
        payload = "\n".join(batch) + "\n"
        output.write(payload)
        self.bytes_written += len(payload.encode("utf-8"))
        self.records_written += len(batch)
        batch.clear()
