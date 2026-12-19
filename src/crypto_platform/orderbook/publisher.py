"""Order book state snapshots and Book Ticker cross-validation."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol

from crypto_platform.orderbook.book import OrderBook, OrderBookState


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    symbol: str
    update_id: int | None
    version: int
    generated_at: datetime
    state: OrderBookState
    bids: tuple[tuple[str, str], ...]
    asks: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class BookTickerDeviation:
    symbol: str
    update_id: int
    observed_at: datetime
    local_bid: tuple[Decimal, Decimal] | None
    local_ask: tuple[Decimal, Decimal] | None
    ticker_bid: tuple[Decimal, Decimal]
    ticker_ask: tuple[Decimal, Decimal]


def validate_book_ticker(
    book: OrderBook, event: dict[str, Any]
) -> BookTickerDeviation | None:
    """Compare a Binance bookTicker BBO to local depth; return deviations."""
    if event.get("s") != book.symbol:
        raise ValueError("Book ticker symbol mismatch")
    update_id = event.get("u")
    if isinstance(update_id, bool) or not isinstance(update_id, int) or update_id < 0:
        raise ValueError("Invalid book ticker update ID")
    try:
        ticker_bid = (Decimal(event["b"]), Decimal(event["B"]))
        ticker_ask = (Decimal(event["a"]), Decimal(event["A"]))
    except (KeyError, InvalidOperation, TypeError) as error:
        raise ValueError("Invalid book ticker price or quantity") from error
    if any(not value.is_finite() or value < 0 for value in (*ticker_bid, *ticker_ask)):
        raise ValueError("Invalid book ticker price or quantity")
    if ticker_bid[0] <= 0 or ticker_ask[0] <= 0:
        raise ValueError("Book ticker prices must be positive")
    local_bid, local_ask = book.best_bid, book.best_ask
    if local_bid == ticker_bid and local_ask == ticker_ask:
        return None
    return BookTickerDeviation(
        symbol=book.symbol,
        update_id=update_id,
        observed_at=datetime.now(UTC),
        local_bid=local_bid,
        local_ask=local_ask,
        ticker_bid=ticker_bid,
        ticker_ask=ticker_ask,
    )


def make_snapshot(book: OrderBook, version: int, depth: int = 20) -> OrderBookSnapshot:
    if version < 0 or depth <= 0:
        raise ValueError("version must be nonnegative and depth must be positive")
    bids = tuple(
        (str(price), str(book.bids[price]))
        for price in sorted(book.bids, reverse=True)[:depth]
    )
    asks = tuple(
        (str(price), str(book.asks[price])) for price in sorted(book.asks)[:depth]
    )
    return OrderBookSnapshot(
        symbol=book.symbol,
        update_id=book.last_update_id,
        version=version,
        generated_at=datetime.now(UTC),
        state=book.state,
        bids=bids,
        asks=asks,
    )


class SnapshotSink(Protocol):
    async def __call__(self, snapshot: OrderBookSnapshot) -> None: ...


class OrderBookStatePublisher:
    """Publish periodic immutable snapshots while the book is valid."""

    def __init__(
        self,
        book: OrderBook,
        sink: SnapshotSink,
        *,
        interval: float = 1.0,
        depth: int = 20,
    ) -> None:
        if interval <= 0 or depth <= 0:
            raise ValueError("interval and depth must be positive")
        self.book = book
        self.sink = sink
        self.interval = interval
        self.depth = depth
        self._version = 0

    async def publish_once(self) -> OrderBookSnapshot:
        snapshot = make_snapshot(self.book, self._version, self.depth)
        await self.sink(snapshot)
        self._version += 1
        return snapshot

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self.publish_once()
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.interval)
            except TimeoutError:
                continue
