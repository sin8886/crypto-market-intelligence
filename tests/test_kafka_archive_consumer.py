import gzip
import json
from types import SimpleNamespace

import pytest

from crypto_platform.clients.kafka_archive_consumer import KafkaArchiveConsumer


class FakeConsumer:
    def __init__(self):
        self.committed = None

    async def commit(self, offsets):
        self.committed = offsets

    async def stop(self):
        pass


@pytest.mark.anyio
async def test_invalid_kafka_json_is_preserved_in_raw_archive(tmp_path):
    fake_consumer = FakeConsumer()
    archive = KafkaArchiveConsumer(
        tmp_path / "raw",
        tmp_path / "dwd",
        batch_size=1,
        consumer_factory=lambda *_args, **_kwargs: fake_consumer,
    )
    archive._after_archive = lambda _segment: None
    message = SimpleNamespace(
        value=b"not-json-day39",
        topic="market.trade.raw",
        partition=1,
        offset=42,
    )

    await archive.process_message(message)

    segment = next((tmp_path / "raw").rglob("*.jsonl.gz"))
    with gzip.open(segment, "rt", encoding="utf-8") as source:
        record = json.loads(source.readline())
    assert record["symbol"] == "UNKNOWN"
    assert record["event_type"] == "invalid_raw"
    assert record["raw_payload"] == "not-json-day39"
    assert record["kafka_offset"] == 42
    assert fake_consumer.committed is not None
