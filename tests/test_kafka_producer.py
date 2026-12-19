import asyncio
import json

import pytest

from crypto_platform.clients.kafka_producer import MarketDataProducer


class FakeProducer:
    def __init__(self, **config):
        self.config = config
        self.sent = []
        self.started = False
        self.stopped = False

    async def start(self):
        self.started = True

    async def send_and_wait(self, topic, *, value, key):
        self.sent.append((topic, value, key))
        return {"topic": topic, "partition": 1, "offset": 4}

    async def stop(self):
        self.stopped = True


def test_producer_routes_symbol_key_and_reliability_config():
    async def scenario():
        instances = []

        def factory(**config):
            instance = FakeProducer(**config)
            instances.append(instance)
            return instance

        producer = MarketDataProducer(producer_factory=factory)
        await producer.start()
        metadata = await producer.send(
            {"e": "trade", "s": "btcusdt", "t": 7, "p": "10.00"}
        )
        client = instances[0]
        assert client.started
        assert client.config["acks"] == "all"
        assert client.config["enable_idempotence"] is True
        assert client.config["compression_type"] == "gzip"
        topic, value, key = client.sent[0]
        assert topic == "market.trade.raw"
        assert key == b"BTCUSDT"
        assert json.loads(value) == {"e": "trade", "s": "btcusdt", "t": 7, "p": "10.00"}
        assert metadata["partition"] == 1
        await producer.close()
        assert client.stopped

    asyncio.run(scenario())


def test_producer_requires_start_and_rejects_unknown_events():
    async def scenario():
        producer = MarketDataProducer(producer_factory=FakeProducer)
        with pytest.raises(RuntimeError, match="not started"):
            await producer.send({"symbol": "BTCUSDT", "event_type": "trade"})
        await producer.start()
        with pytest.raises(ValueError, match="unsupported Kafka event type"):
            await producer.send({"symbol": "BTCUSDT", "event_type": "unknown"})
        await producer.close()

    asyncio.run(scenario())
