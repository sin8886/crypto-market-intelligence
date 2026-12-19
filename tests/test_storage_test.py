import asyncio
import json

import pytest

from scripts.validation import storage_test


def test_writer_drains_queue_and_persists_all_records(tmp_path):
    async def run():
        queue = asyncio.Queue()
        counts, stats = {}, {"bytes_written": 0, "writer_error": None}
        task = asyncio.create_task(storage_test.writer(queue, tmp_path, counts, stats))
        for stream in storage_test.STREAMS:
            await queue.put({"stream": stream, "raw_payload": "{}"})
        await queue.put(None)
        await queue.join()
        await task
        assert sum(counts.values()) == len(storage_test.STREAMS)
        assert stats["bytes_written"] > 0
        assert storage_test.reconcile_jsonl(tmp_path, counts)["passed"]

    asyncio.run(run())


def test_writer_failure_propagates_and_marks_queue_items_done(tmp_path, monkeypatch):
    original = storage_test.Path.open

    def failing_open(path, *args, **kwargs):
        if str(path).endswith("btcusdt_depth_100ms.jsonl"):
            raise OSError("disk unavailable")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(storage_test.Path, "open", failing_open)

    async def run():
        queue = asyncio.Queue()
        stats = {"bytes_written": 0, "writer_error": None}
        task = asyncio.create_task(storage_test.writer(queue, tmp_path, {}, stats))
        with pytest.raises(OSError, match="disk unavailable"):
            await task
        assert "disk unavailable" in stats["writer_error"]

    asyncio.run(run())


def test_reconciliation_reports_malformed_and_count_discrepancies(tmp_path):
    for index, stream in enumerate(storage_test.STREAMS):
        path = tmp_path / (stream.replace("@", "_") + ".jsonl")
        path.write_text(json.dumps({"stream": stream}) + "\\n", encoding="utf-8")
        if index == 0:
            path.write_text(path.read_text() + "{broken\\n", encoding="utf-8")
    result = storage_test.reconcile_jsonl(tmp_path, {s: 2 for s in storage_test.STREAMS})
    assert not result["passed"]
    assert result["malformed_lines"]
    assert result["discrepancies"]


def test_record_connected_elapsed_includes_final_partial_interval(monkeypatch):
    session = {"connected_seconds": 12.0}
    total, session_total = storage_test.record_connected_elapsed(
        connection_start=100.0,
        connected_duration=30.0,
        session=session,
        now=100.75,
    )
    assert total == pytest.approx(30.75)
    assert session_total == pytest.approx(12.75)


def test_shutdown_writer_returns_when_writer_failed_and_queue_is_full():
    async def run():
        queue = asyncio.Queue(maxsize=1)
        await queue.put({"pending": "record"})

        async def failed_writer():
            raise OSError("writer crashed")

        task = asyncio.create_task(failed_writer())
        await asyncio.sleep(0)
        errors = []
        await asyncio.wait_for(
            storage_test.shutdown_writer(queue, task, errors, enqueue_timeout=0.1),
            timeout=0.5,
        )
        assert any("writer crashed" in error for error in errors)
        assert queue.qsize() == 1

    asyncio.run(run())
