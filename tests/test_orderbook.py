
from decimal import Decimal, localcontext
from types import SimpleNamespace

import pytest

from crypto_platform.orderbook.book import OrderBook, OrderBookState


@pytest.fixture
def snapshot():
    return SimpleNamespace(
        symbol="BTCUSDT",
        last_update_id=100,
        bids=(
            ("60000.10", "1.5"),
            ("60000.00", "2.0"),
        ),
        asks=(
            ("60000.20", "1.0"),
            ("60000.30", "3.0"),
        ),
    )


@pytest.fixture
def book(snapshot):
    order_book = OrderBook(symbol="BTCUSDT")
    order_book.load_snapshot(snapshot)
    return order_book


def make_event(
    first_update_id=101,
    final_update_id=101,
    bids=None,
    asks=None,
    symbol="BTCUSDT",
):
    return {
        "e": "depthUpdate",
        "s": symbol,
        "U": first_update_id,
        "u": final_update_id,
        "b": bids or [],
        "a": asks or [],
    }


def test_load_snapshot_initializes_order_book(snapshot):
    book = OrderBook(symbol="BTCUSDT")

    book.load_snapshot(snapshot)

    assert book.last_update_id == 100
    assert book.is_synchronized is True
    assert len(book.bids) == 2
    assert len(book.asks) == 2
    assert book.state is OrderBookState.SYNCHRONIZED


def test_order_book_state_transitions_empty_invalid_synchronized(snapshot):
    book = OrderBook(symbol="BTCUSDT")
    assert book.state is OrderBookState.EMPTY

    book.invalidate()
    assert book.state is OrderBookState.INVALID
    with pytest.raises(RuntimeError, match="not synchronized"):
        book.apply_update(make_event())

    book.load_snapshot(snapshot)
    assert book.state is OrderBookState.SYNCHRONIZED


def test_snapshot_uses_decimal_precision(book):
    assert Decimal("60000.10") in book.bids
    assert book.bids[Decimal("60000.10")] == Decimal("1.5")


def test_snapshot_symbol_mismatch_is_rejected(snapshot):
    book = OrderBook(symbol="ETHUSDT")

    with pytest.raises(ValueError, match="symbol mismatch"):
        book.load_snapshot(snapshot)


def test_best_bid_and_ask(book):
    assert book.best_bid == (
        Decimal("60000.10"),
        Decimal("1.5"),
    )
    assert book.best_ask == (
        Decimal("60000.20"),
        Decimal("1.0"),
    )


def test_bbo_spread_mid_and_microprice(book):
    assert book.spread == Decimal("0.10")
    assert book.mid_price == Decimal("60000.15")
    with localcontext() as context:
        context.prec = 34
        expected = (
            Decimal("60000.20") * Decimal("1.5")
            + Decimal("60000.10") * Decimal("1.0")
        ) / Decimal("2.5")
    assert book.microprice == expected


def test_depth_and_imbalance_support_top_n(book):
    book.apply_update(
        make_event(
            bids=[["60000.05", "2.5"]],
            asks=[["60000.25", "3.0"]],
        )
    )

    assert book.depth(levels=1) == (Decimal("1.5"), Decimal("1.0"))
    assert book.depth() == (Decimal("6.0"), Decimal("7.0"))
    with localcontext() as context:
        context.prec = 34
        expected = Decimal("-1") / Decimal("13")
    assert book.depth_imbalance() == expected


def test_metrics_return_none_for_missing_bbo_or_empty_depth():
    book = OrderBook("BTCUSDT")
    assert book.spread is None
    assert book.mid_price is None
    assert book.microprice is None
    assert book.depth_imbalance() is None


def test_book_price_metrics_fit_clickhouse_scale():
    book = OrderBook("BTCUSDT")
    book.bids = {Decimal("0.00000000000000000000000000000000000001"): Decimal("1")}
    book.asks = {Decimal("0.00000000000000000000000000000000000002"): Decimal("1")}

    expected = Decimal("0.00000000000000000000000000000000000002")
    assert book.mid_price == expected
    assert book.microprice == expected


def test_depth_rejects_nonpositive_level_count(book):
    with pytest.raises(ValueError, match="levels must be positive"):
        book.depth(levels=0)


def test_update_adds_new_price_level(book):
    event = make_event(
        bids=[["60000.15", "2.5"]],
    )

    book.apply_update(event)

    assert book.bids[Decimal("60000.15")] == Decimal("2.5")
    assert book.last_update_id == 101


def test_update_changes_existing_quantity(book):
    event = make_event(
        bids=[["60000.10", "4.0"]],
    )

    book.apply_update(event)

    assert book.bids[Decimal("60000.10")] == Decimal("4.0")


def test_absolute_quantity_update_replaces_instead_of_adding(book):
    book.apply_update(make_event(bids=[["60000.10", "4.0"]]))
    book.apply_update(
        make_event(first_update_id=102, final_update_id=102,
                   bids=[["60000.10", "1.25"]])
    )

    assert book.bids[Decimal("60000.10")] == Decimal("1.25")
    assert book.last_update_id == 102


def test_zero_quantity_removes_price_level(book):
    event = make_event(
        bids=[["60000.10", "0"]],
    )

    book.apply_update(event)

    assert Decimal("60000.10") not in book.bids


def test_ask_update(book):
    event = make_event(
        asks=[["60000.20", "5.0"]],
    )

    book.apply_update(event)

    assert book.asks[Decimal("60000.20")] == Decimal("5.0")


def test_stale_event_is_ignored(book):
    event = make_event(
        first_update_id=99,
        final_update_id=100,
        bids=[["60000.10", "9.0"]],
    )

    book.apply_update(event)

    assert book.bids[Decimal("60000.10")] == Decimal("1.5")
    assert book.last_update_id == 100


def test_duplicate_event_is_ignored(book):
    event = make_event(bids=[["60000.10", "4.0"]])
    book.apply_update(event)
    book.apply_update(event)

    assert book.bids[Decimal("60000.10")] == Decimal("4.0")
    assert book.last_update_id == 101


def test_overlapping_event_is_applied_once_without_gap(book):
    book.apply_update(make_event(first_update_id=100, final_update_id=101))
    book.apply_update(
        make_event(first_update_id=101, final_update_id=102,
                   asks=[["60000.20", "2.5"]])
    )

    assert book.asks[Decimal("60000.20")] == Decimal("2.5")
    assert book.last_update_id == 102


def test_out_of_order_stale_event_after_newer_update_is_ignored(book):
    book.apply_update(make_event(101, 103, bids=[["60000.10", "7"]]))
    book.apply_update(make_event(101, 102, bids=[["60000.10", "9"]]))

    assert book.bids[Decimal("60000.10")] == Decimal("7")
    assert book.last_update_id == 103


def test_missing_update_invalidates_and_snapshot_restart_recovers(book, snapshot):
    with pytest.raises(RuntimeError, match="sequence gap"):
        book.apply_update(make_event(103, 104))
    assert book.state is OrderBookState.INVALID
    with pytest.raises(RuntimeError, match="not synchronized"):
        book.apply_update(make_event(101, 101))

    book.load_snapshot(snapshot)
    assert book.state is OrderBookState.SYNCHRONIZED
    assert book.last_update_id == snapshot.last_update_id


def test_repeated_duplicate_events_do_not_change_book(book):
    event = make_event(101, 102, asks=[["60000.20", "8.0"]])
    book.apply_update(event)
    state = book.bids.copy(), book.asks.copy(), book.last_update_id
    for _ in range(3):
        book.apply_update(event)

    assert (book.bids, book.asks, book.last_update_id) == state


def test_best_levels_are_price_sorted_independent_of_insertion_order(book):
    book.apply_update(
        make_event(
            bids=[["60000.15", "1"], ["60000.25", "2"]],
            asks=[["60000.40", "1"], ["60000.10", "2"]],
        )
    )

    assert book.best_bid == (Decimal("60000.25"), Decimal("2"))
    assert book.best_ask == (Decimal("60000.10"), Decimal("2"))


def test_sequence_gap_invalidates_order_book(book):
    event = make_event(
        first_update_id=102,
        final_update_id=102,
    )

    with pytest.raises(RuntimeError, match="sequence gap"):
        book.apply_update(event)

    assert book.is_synchronized is False
    assert book.state is OrderBookState.INVALID


def test_unsynchronized_book_rejects_updates():
    book = OrderBook(symbol="BTCUSDT")

    with pytest.raises(RuntimeError, match="not synchronized"):
        book.apply_update(make_event())


def test_update_symbol_mismatch_is_rejected(book):
    event = make_event(symbol="ETHUSDT")

    with pytest.raises(ValueError, match="symbol mismatch"):
        book.apply_update(event)


@pytest.mark.parametrize(
    ("price", "quantity"),
    [
        ("0", "1"),
        ("-1", "1"),
        ("60000", "-1"),
        ("NaN", "1"),
        ("Infinity", "1"),
    ],
)
def test_invalid_update_values_are_rejected(book, price, quantity):
    event = make_event(
        bids=[[price, quantity]],
    )

    with pytest.raises(ValueError):
        book.apply_update(event)


def test_invalid_update_does_not_partially_modify_book(book):
    original_bids = book.bids.copy()
    original_update_id = book.last_update_id

    event = make_event(
        bids=[
            ["60000.15", "2.0"],
            ["invalid", "3.0"],
        ],
    )

    with pytest.raises(ValueError):
        book.apply_update(event)

    assert book.bids == original_bids
    assert book.last_update_id == original_update_id

def test_invalid_ask_does_not_partially_modify_bids(book):
    original_bids = book.bids.copy()
    original_asks = book.asks.copy()
    original_update_id = book.last_update_id

    event = make_event(
        bids=[["60000.15", "2.0"]],
        asks=[["invalid", "3.0"]],
    )

    with pytest.raises(ValueError):
        book.apply_update(event)

    assert book.bids == original_bids
    assert book.asks == original_asks
    assert book.last_update_id == original_update_id
    assert book.is_synchronized is True
