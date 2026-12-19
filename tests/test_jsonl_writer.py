import asyncio
import json

import pytest

from crypto_platform.storage.jsonl_writer import BoundedJsonlWriter


def test_batches_records_to_jsonl_and_tracks_queue_metrics(tmp_path):
    async def scenario():
        writer = BoundedJsonlWriter(
            tmp_path / "events.jsonl", queue_capacity=3, batch_size=2
        )
        writer.start()
        await writer.put({"id": 1})
        await writer.put({"id": 2})
        await writer.put({"id": 3})
        await writer.close()

        lines = (tmp_path / "events.jsonl").read_text().splitlines()
        records = [json.loads(line) for line in lines]
        assert records == [{"id": 1}, {"id": 2}, {"id": 3}]
        assert writer.records_written == 3
        assert writer.bytes_written == (tmp_path / "events.jsonl").stat().st_size
        assert writer.queue_capacity == 3
        assert writer.queue_watermark == 0

    asyncio.run(scenario())


def test_queue_full_applies_blocking_backpressure(tmp_path):
    async def scenario():
        writer = BoundedJsonlWriter(
            tmp_path / "events.jsonl", queue_capacity=1, batch_size=10
        )
        gate = asyncio.Event()
        original_run = writer._run

        async def delayed_run():
            await gate.wait()
            await original_run()

        writer._run = delayed_run
        writer.start()
        await writer.put({"id": 1})
        blocked_put = asyncio.create_task(writer.put({"id": 2}))
        await asyncio.sleep(0)
        assert not blocked_put.done()
        assert writer.queue_size == 1
        assert writer.queue_watermark == 1

        gate.set()
        await blocked_put
        await writer.close()
        assert writer.records_written == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("capacity,batch,interval", [(0, 1, 1), (1, 0, 1), (1, 1, 0)])
def test_rejects_invalid_writer_limits(tmp_path, capacity, batch, interval):
    with pytest.raises(ValueError):
        BoundedJsonlWriter(
            tmp_path / "events.jsonl",
            queue_capacity=capacity,
            batch_size=batch,
            flush_interval=interval,
        )
