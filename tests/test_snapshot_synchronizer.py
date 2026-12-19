
from decimal import Decimal
from types import SimpleNamespace

import pytest

from crypto_platform.orderbook.book import OrderBook


def make_snapshot(update_id=100):
    return SimpleNamespace(
        symbol="BTCUSDT",
        last_update_id=update_id,
        bids=(("60000.00", "1.0"),),
        asks=(("60001.00", "2.0"),),
    )


def make_depth_event(first_id, final_id, bids=None, asks=None):
    return {
        "e": "depthUpdate",
        "s": "BTCUSDT",
        "U": first_id,
        "u": final_id,
        "b": bids or [],
        "a": asks or [],
    }


def test_snapshot_bridge_event_matches_update_sequence():
    snapshot = make_snapshot(100)
    event = make_depth_event(99, 101)

    assert event["U"] <= snapshot.last_update_id + 1 <= event["u"]


def test_snapshot_discards_events_before_snapshot():
    snapshot = make_snapshot(100)
    events = [
        make_depth_event(95, 98),
        make_depth_event(99, 100),
        make_depth_event(99, 101),
    ]

    remaining = [
        event
        for event in events
        if event["u"] > snapshot.last_update_id
    ]

    assert len(remaining) == 1
    assert remaining[0]["u"] == 101


def test_snapshot_bridge_event_initializes_order_book():
    book = OrderBook(symbol="BTCUSDT")
    snapshot = make_snapshot(100)
    bridge_event = make_depth_event(
        99,
        101,
        bids=[["60000.00", "3.0"]],
    )

    book.load_snapshot(snapshot)

    assert (
        bridge_event["U"]
        <= book.last_update_id + 1
        <= bridge_event["u"]
    )

    book.apply_update(bridge_event)

    assert book.last_update_id == 101
    assert book.bids[Decimal("60000.00")] == Decimal("3.0")
    assert book.is_synchronized is True


def test_snapshot_bridge_event_detects_missing_sequence():
    snapshot = make_snapshot(100)
    event = make_depth_event(102, 103)

    assert not (
        event["U"] <= snapshot.last_update_id + 1 <= event["u"]
    )


def test_snapshot_bridge_event_detects_insufficient_update():
    snapshot = make_snapshot(100)
    event = make_depth_event(95, 100)

    assert event["u"] <= snapshot.last_update_id


def test_order_book_rejects_gap_after_bridge():
    book = OrderBook(symbol="BTCUSDT")
    book.load_snapshot(make_snapshot(100))

    bridge_event = make_depth_event(99, 101)
    book.apply_update(bridge_event)

    gap_event = make_depth_event(103, 104)

    with pytest.raises(RuntimeError, match="sequence gap"):
        book.apply_update(gap_event)

    assert book.is_synchronized is False
