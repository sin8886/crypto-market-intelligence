import asyncio
import json
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition

from crypto_platform.clients.orderbook_consumer import OrderBookKafkaConsumer


class FakeConsumer:
    def __init__(self, *topics, **config):
        self.topics = topics
        self.config = config
        self.commits = []
        self.stopped = False

    async def commit(self, offsets):
        self.commits.append(offsets)

    async def stop(self):
        self.stopped = True

    def assignment(self):
        return {TopicPartition("market.depth.raw", 0)}

    async def end_offsets(self, partitions):
        return {next(iter(partitions)): 12}

    async def position(self, partition):
        return 8


def msg(event, offset=0):
    return SimpleNamespace(
        value=json.dumps(event).encode(),
        topic="market.depth.raw",
        partition=0,
        offset=offset,
    )


def test_consumer_commits_only_after_successful_book_apply():
    async def scenario():
        consumer = None

        def factory(*args, **kwargs):
            nonlocal consumer
            consumer = FakeConsumer(*args, **kwargs)
            return consumer

        async def snapshot_loader(symbol):
            return SimpleNamespace(
                symbol=symbol,
                last_update_id=100,
                bids=(("100", "1"),),
                asks=(("101", "1"),),
            )

        engine = OrderBookKafkaConsumer(
            snapshot_loader=snapshot_loader, consumer_factory=factory
        )
        assert consumer.config["enable_auto_commit"] is False
        await engine.process_message(
            msg({"e": "depthUpdate", "s": "BTCUSDT", "U": 101, "u": 101, "b": [], "a": []})
        )
        assert consumer.commits[0].popitem()[1] == 1
        assert engine.books["BTCUSDT"].last_update_id == 101

        with pytest.raises(RuntimeError, match="sequence gap"):
            await engine.process_message(
                msg(
                    {
                        "e": "depthUpdate", "s": "BTCUSDT", "U": 103,
                        "u": 103, "b": [], "a": [],
                    },
                    offset=1,
                )
            )
        assert len(consumer.commits) == 1

    asyncio.run(scenario())


def test_consumer_lag_and_clean_shutdown():
    async def scenario():
        async def snapshot_loader(symbol):
            raise AssertionError("not called")

        instance = None

        def factory(*args, **kwargs):
            nonlocal instance
            instance = FakeConsumer(*args, **kwargs)
            return instance

        engine = OrderBookKafkaConsumer(snapshot_loader=snapshot_loader, consumer_factory=factory)
        lag = await engine.lag_by_partition()
        assert list(lag.values()) == [4]
        await engine.stop()
        assert instance.stopped

    asyncio.run(scenario())
