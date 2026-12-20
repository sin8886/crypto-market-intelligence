"""Persist Kafka raw-topic records as committed compressed archive segments."""

from __future__ import annotations

import asyncio
import os
import signal
from pathlib import Path

from crypto_platform.clients.kafka_archive_consumer import KafkaArchiveConsumer


async def main() -> None:
    raw_root = Path(os.getenv("RAW_ARCHIVE_ROOT", "data/raw/archive"))
    dwd_root = Path(os.getenv("DWD_OUTPUT_ROOT", "data/processed/dwd"))
    consumer = KafkaArchiveConsumer(
        raw_root,
        dwd_root,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        group_id=os.getenv("RAW_ARCHIVE_GROUP_ID", "raw-archive"),
        flush_interval_seconds=float(os.getenv("RAW_ARCHIVE_FLUSH_INTERVAL_SECONDS", "5")),
    )
    loop = asyncio.get_running_loop()
    stop_requested = asyncio.Event()
    loop.add_signal_handler(signal.SIGINT, stop_requested.set)
    run_task: asyncio.Task[None] | None = None
    stop_task = asyncio.create_task(stop_requested.wait())
    try:
        await consumer.start()
        run_task = asyncio.create_task(consumer.run())
        done, _ = await asyncio.wait(
            {run_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if run_task in done:
            await run_task
    finally:
        if run_task is not None and not run_task.done():
            run_task.cancel()
        if not stop_task.done():
            stop_task.cancel()
        await asyncio.gather(
            *(task for task in (run_task, stop_task) if task is not None),
            return_exceptions=True,
        )
        try:
            await consumer.stop()
        finally:
            loop.remove_signal_handler(signal.SIGINT)


if __name__ == "__main__":
    asyncio.run(main())
