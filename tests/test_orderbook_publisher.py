import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest

from crypto_platform.orderbook.book import OrderBook
from crypto_platform.orderbook.publisher import (
    OrderBookStatePublisher,
    make_snapshot,
    validate_book_ticker,
)


@pytest.fixture
def book():
    result = OrderBook("BTCUSDT")
    result.load_snapshot(
        SimpleNamespace(
            symbol="BTCUSDT",
            last_update_id=77,
            bids=(("100.00", "2"), ("99", "4")),
            asks=(("101.00", "3"), ("102", "5")),
        )
    )
    return result


def test_book_ticker_match_has_no_deviation(book):
    assert validate_book_ticker(
        book,
        {"s": "BTCUSDT", "u": 80, "b": "100.00", "B": "2", "a": "101.00", "A": "3"},
    ) is None


def test_book_ticker_deviation_is_recorded(book):
    deviation = validate_book_ticker(
        book,
        {"s": "BTCUSDT", "u": 81, "b": "99", "B": "1", "a": "101", "A": "3"},
    )
    assert deviation is not None
    assert deviation.update_id == 81
    assert deviation.local_bid == (Decimal("100.00"), Decimal("2"))
    assert deviation.ticker_bid == (Decimal("99"), Decimal("1"))


def test_snapshot_carries_update_id_version_time_and_sorted_depth(book):
    snapshot = make_snapshot(book, version=4, depth=1)
    assert snapshot.update_id == 77
    assert snapshot.version == 4
    assert snapshot.generated_at.tzinfo is not None
    assert snapshot.bids == (("100.00", "2"),)
    assert snapshot.asks == (("101.00", "3"),)


def test_publisher_increments_version_and_stops_cleanly(book):
    async def scenario():
        published = []

        async def sink(snapshot):
            published.append(snapshot)

        publisher = OrderBookStatePublisher(book, sink, interval=0.001)
        stop = asyncio.Event()

        async def stop_after_two():
            while len(published) < 2:
                await asyncio.sleep(0)
            stop.set()

        await asyncio.gather(publisher.run(stop), stop_after_two())
        assert [item.version for item in published] == [0, 1]

    asyncio.run(scenario())


def test_rejects_book_ticker_for_wrong_symbol(book):
    with pytest.raises(ValueError, match="symbol mismatch"):
        validate_book_ticker(book, {"s": "ETHUSDT"})
