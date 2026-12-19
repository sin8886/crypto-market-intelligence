
import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest

from crypto_platform.clients.snapshot_synchronizer import SnapshotSynchronizer
from crypto_platform.orderbook.book import OrderBook


class FakeRestClient:
    async def get_depth_snapshot(self, symbol, limit=100):
        return SimpleNamespace(
            symbol=symbol,
            last_update_id=100,
            bids=(("60000.00", "1.0"),),
            asks=(("60001.00", "2.0"),),
        )


class FakeWebSocketClient:
    def __init__(self, messages):
        self.messages = asyncio.Queue()
        for message in messages:
            self.messages.put_nowait(message)
        self.connected = False
        self.closed = False

    async def connect(self):
        self.connected = True

    async def receive(self):
        return await self.messages.get()

    async def close(self):
        self.closed = True


def make_message(event_type, data):
    return SimpleNamespace(
        symbol="BTCUSDT",
        event_type=event_type,
        data=data,
    )


def make_depth(first_id, final_id, bids=None, asks=None):
    return {
        "e": "depthUpdate",
        "s": "BTCUSDT",
        "U": first_id,
        "u": final_id,
        "b": bids or [],
        "a": asks or [],
    }


async def _test_synchronize_applies_snapshot_and_bridge_event():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(95, 100)),
            make_message(
                "depthUpdate",
                make_depth(99, 101, bids=[["60000.00", "3.0"]]),
            ),
        ]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, book
    )

    try:
        result = await synchronizer.synchronize()

        assert result is book
        assert book.is_synchronized is True
        assert book.snapshot_update_id == 100
        assert book.last_update_id == 101
        assert book.bids[Decimal("60000.00")] == Decimal("3.0")
    finally:
        await synchronizer.close()


def test_synchronize_applies_snapshot_and_bridge_event():
    asyncio.run(_test_synchronize_applies_snapshot_and_bridge_event())


async def _test_trade_messages_are_not_added_to_order_book_buffer():
    websocket = FakeWebSocketClient(
        [
            make_message(
                "trade",
                {"e": "trade", "s": "BTCUSDT", "t": 1},
            ),
            make_message("depthUpdate", make_depth(99, 101)),
            make_message(
                "trade",
                {"e": "trade", "s": "BTCUSDT", "t": 2},
            ),
            make_message(
                "depthUpdate",
                make_depth(102, 102, asks=[["60001.00", "4.0"]]),
            ),
        ]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, book
    )

    try:
        await synchronizer.synchronize()
        await synchronizer.process_next_update()

        assert book.last_update_id == 102
        assert book.asks[Decimal("60001.00")] == Decimal("4.0")
        assert synchronizer._buffer.empty()
    finally:
        await synchronizer.close()


def test_trade_messages_are_not_added_to_order_book_buffer():
    asyncio.run(_test_trade_messages_are_not_added_to_order_book_buffer())


async def _test_process_next_update_rejects_unsynchronized_book():
    websocket = FakeWebSocketClient([])
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, OrderBook("BTCUSDT")
    )

    with pytest.raises(RuntimeError, match="not synchronized"):
        await synchronizer.process_next_update()

    await synchronizer.close()


def test_process_next_update_rejects_unsynchronized_book():
    asyncio.run(_test_process_next_update_rejects_unsynchronized_book())


async def _test_close_stops_receiver_and_closes_websocket():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(99, 101)),
        ]
    )
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, OrderBook("BTCUSDT")
    )

    await synchronizer.synchronize()
    await synchronizer.close()

    assert websocket.closed is True
    assert synchronizer._receiver_task is None


def test_close_stops_receiver_and_closes_websocket():
    asyncio.run(_test_close_stops_receiver_and_closes_websocket())

async def _test_buffer_overflow_is_detected():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(99, 101)),
            make_message("depthUpdate", make_depth(102, 102)),
        ]
    )
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT",
        FakeRestClient(),
        websocket,
        OrderBook("BTCUSDT"),
        buffer_limit=1,
    )

    await synchronizer.websocket_client.connect()
    synchronizer._receiver_task = asyncio.create_task(
        synchronizer._receive_depth_events()
    )

    await synchronizer._receiver_task

    with pytest.raises(RuntimeError, match="buffer overflow"):
        await synchronizer._next_buffered_event()

    await synchronizer.close()


def test_buffer_overflow_is_detected():
    asyncio.run(_test_buffer_overflow_is_detected())

class FailingRestClient:
    async def get_depth_snapshot(self, symbol, limit=100):
        raise RuntimeError("REST snapshot request failed")


async def _test_rest_failure_invalidates_order_book():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(99, 101)),
        ]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT",
        FailingRestClient(),
        websocket,
        book,
    )

    with pytest.raises(
        RuntimeError,
        match="REST snapshot request failed",
    ):
        await synchronizer.synchronize()

    assert book.is_synchronized is False
    assert synchronizer._synchronized is False
    assert websocket.closed is True
    assert synchronizer._receiver_task is None

    await synchronizer.close()


def test_rest_failure_invalidates_order_book():
    asyncio.run(_test_rest_failure_invalidates_order_book())

class FailingWebSocketClient(FakeWebSocketClient):
    async def receive(self):
        raise RuntimeError("WebSocket receive failed")


async def _test_websocket_receiver_failure_is_detected():
    websocket = FailingWebSocketClient([])
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT",
        FakeRestClient(),
        websocket,
        OrderBook("BTCUSDT"),
    )

    with pytest.raises(RuntimeError, match="WebSocket receiver failed"):
        await synchronizer.synchronize()

    assert websocket.closed is True
    assert synchronizer._receiver_task is None
    assert synchronizer._synchronized is False
    assert synchronizer.order_book.is_synchronized is False

    await synchronizer.close()


def test_websocket_receiver_failure_is_detected():
    asyncio.run(_test_websocket_receiver_failure_is_detected())
async def _test_sequence_gap_invalidates_synchronizer_and_order_book():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(99, 101)),
            make_message(
                "depthUpdate",
                make_depth(103, 104, bids=[["60000.00", "5.0"]]),
            ),
        ]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, book
    )

    try:
        await synchronizer.synchronize()

        assert synchronizer._synchronized is True
        assert book.is_synchronized is True

        with pytest.raises(
            RuntimeError,
            match="sequence gap detected",
        ):
            await synchronizer.process_next_update()

        assert synchronizer._synchronized is False
        assert book.is_synchronized is False
        assert book.last_update_id == 101
    finally:
        await synchronizer.close()


def test_sequence_gap_invalidates_synchronizer_and_order_book():
    asyncio.run(
        _test_sequence_gap_invalidates_synchronizer_and_order_book()
    )


async def _test_resynchronize_recovers_after_sequence_gap():
    websocket = FakeWebSocketClient(
        [
            make_message("depthUpdate", make_depth(99, 101)),
            make_message("depthUpdate", make_depth(103, 104)),
        ]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT", FakeRestClient(), websocket, book
    )

    try:
        await synchronizer.synchronize()
        with pytest.raises(RuntimeError, match="sequence gap"):
            await synchronizer.process_next_update()
        assert book.state.value == "invalid"

        websocket.messages.put_nowait(
            make_message(
                "depthUpdate",
                make_depth(99, 101, bids=[["60000.00", "4.0"]]),
            )
        )
        await synchronizer.resynchronize()

        assert book.state.value == "synchronized"
        assert book.snapshot_update_id == 100
        assert book.last_update_id == 101
        assert book.bids[Decimal("60000.00")] == Decimal("4.0")
    finally:
        await synchronizer.close()


def test_resynchronize_recovers_after_sequence_gap():
    asyncio.run(_test_resynchronize_recovers_after_sequence_gap())
async def _test_buffer_overflow_after_sync_invalidates_order_book():
    websocket = FakeWebSocketClient(
        [make_message("depthUpdate", make_depth(99, 101))]
    )
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT",
        FakeRestClient(),
        websocket,
        book,
        buffer_limit=1,
    )

    try:
        await synchronizer.synchronize()

        assert synchronizer._synchronized is True
        assert book.is_synchronized is True

        websocket.messages.put_nowait(
            make_message("depthUpdate", make_depth(102, 102))
        )
        websocket.messages.put_nowait(
            make_message("depthUpdate", make_depth(103, 103))
        )

        await synchronizer._receiver_task

        with pytest.raises(RuntimeError, match="buffer overflow"):
            await synchronizer.process_next_update()

        assert synchronizer._synchronized is False
        assert book.is_synchronized is False
    finally:
        await synchronizer.close()


def test_buffer_overflow_after_sync_invalidates_order_book():
    asyncio.run(
        _test_buffer_overflow_after_sync_invalidates_order_book()
    )

async def _test_snapshot_bridge_timeout():
    websocket = FakeWebSocketClient([])
    book = OrderBook("BTCUSDT")
    synchronizer = SnapshotSynchronizer(
        "BTCUSDT",
        FakeRestClient(),
        websocket,
        book,
        bridge_timeout=0.1,
    )

    try:
        with pytest.raises(TimeoutError, match="Snapshot bridge timed out"):
            await synchronizer.synchronize()

        assert websocket.closed is True
        assert synchronizer._receiver_task is None
    finally:
        await synchronizer.close()


def test_snapshot_bridge_timeout():
    asyncio.run(_test_snapshot_bridge_timeout())


def test_snapshot_synchronizer_rejects_nonpositive_bridge_timeout():
    with pytest.raises(ValueError, match="bridge_timeout must be positive"):
        SnapshotSynchronizer(
            "BTCUSDT",
            FakeRestClient(),
            FakeWebSocketClient([]),
            OrderBook("BTCUSDT"),
            bridge_timeout=0,
        )
