import asyncio
import json
from types import SimpleNamespace

import pytest

from crypto_platform.clients.validated_stream import ValidatedKafkaStream
from crypto_platform.processing.stream_validation import (
    quarantine_record,
    validate_market_message,
)


def test_valid_trade_is_typed_and_keeps_exact_price_strings():
    result = validate_market_message(
        json.dumps(
            {
                "e": "trade", "s": "BTCUSDT", "t": 1, "p": "1.2300",
                "q": "0.0100", "T": 2, "E": 3, "m": False,
            }
        )
    )
    assert result["price"] == "1.2300"
    assert result["quantity"] == "0.0100"


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"not-json", "INVALID_JSON"),
        (json.dumps({"e": "other"}), "UNSUPPORTED_EVENT_TYPE"),
        (json.dumps({"e": "trade", "s": "BTCUSDT"}), "MISSING_REQUIRED_FIELD"),
    ],
)
def test_invalid_events_have_classified_errors(value, reason):
    with pytest.raises(ValueError, match=reason):
        validate_market_message(value)


def test_quarantine_retains_raw_message_and_kafka_coordinates():
    result = quarantine_record(
        b"bad", ValueError("INVALID_JSON: broken"),
        topic="market.trade.raw", partition=2, offset=8,
    )
    assert result["reason_code"] == "INVALID_JSON"
    assert result["raw_payload"] == "bad"
    assert result["source_offset"] == 8


def test_kafka_stream_routes_valid_and_invalid_then_commits():
    class FakeConsumer:
        def __init__(self, *args, **kwargs):
            self.commits = []

        async def commit(self, offsets):
            self.commits.append(offsets)

    class FakeProducer:
        def __init__(self, **kwargs):
            self.sent = []

        async def send_and_wait(self, topic, *, value, key):
            self.sent.append((topic, json.loads(value), key))

    async def scenario():
        consumers, producers = [], []

        def consumer_factory(*args, **kwargs):
            consumer = FakeConsumer(*args, **kwargs)
            consumers.append(consumer)
            return consumer

        def producer_factory(**kwargs):
            producer = FakeProducer(**kwargs)
            producers.append(producer)
            return producer

        stream = ValidatedKafkaStream(
            consumer_factory=consumer_factory,
            producer_factory=producer_factory,
        )
        trade = json.dumps(
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "1", "q": "2", "T": 3, "E": 4, "m": False}
        ).encode()
        malformed = b"bad"
        assert await stream.process_message(
            SimpleNamespace(value=trade, topic="market.trade.raw", partition=0, offset=2, key=None)
        ) == stream.VALID_TOPIC
        assert await stream.process_message(
            SimpleNamespace(
                value=malformed,
                topic="market.trade.raw",
                partition=0,
                offset=3,
                key=None,
            )
        ) == stream.QUARANTINE_TOPIC
        sent = producers[0].sent
        assert sent[0][0] == stream.VALID_TOPIC
        assert sent[1][0] == stream.QUARANTINE_TOPIC
        assert sent[1][1]["source_offset"] == 3
        assert len(consumers[0].commits) == 2

    asyncio.run(scenario())
