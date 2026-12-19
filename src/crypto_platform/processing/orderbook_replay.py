"""Replay archived Binance depth events into an order book."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from crypto_platform.clients.rest_client import DepthSnapshot
from crypto_platform.orderbook.book import OrderBook


def restore_state(state: dict[str, Any]) -> OrderBook:
    """Restore a previously published local state snapshot."""
    book = OrderBook(symbol=state["symbol"])
    snapshot = DepthSnapshot(
        symbol=state["symbol"],
        last_update_id=int(state["update_id"]),
        bids=tuple(tuple(level) for level in state["bids"]),
        asks=tuple(tuple(level) for level in state["asks"]),
    )
    book.load_snapshot(snapshot)
    return book


def replay_depth_events(
    source: str | Path,
    *,
    symbol: str,
    initial_snapshot: DepthSnapshot | None = None,
    state_snapshot: dict[str, Any] | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    online_snapshot: DepthSnapshot | None = None,
) -> dict[str, Any]:
    """Replay matching raw depth events in a UTC time range and summarize parity."""
    if (initial_snapshot is None) == (state_snapshot is None):
        raise ValueError("provide exactly one of initial_snapshot or state_snapshot")
    for bound in (start_time, end_time):
        if bound is not None and (bound.tzinfo is None or bound.utcoffset() is None):
            raise ValueError("time range bounds must be timezone-aware")
    if start_time and end_time and start_time > end_time:
        raise ValueError("start_time must not be after end_time")

    book = restore_state(state_snapshot) if state_snapshot is not None else OrderBook(symbol)
    if initial_snapshot is not None:
        book.load_snapshot(initial_snapshot)

    path = Path(source)
    opener = gzip.open if path.suffix == ".gz" else open
    applied = 0
    ignored = 0
    warmup = 0
    with opener(path, "rt", encoding="utf-8") as input_file:
        for line_number, line in enumerate(input_file, start=1):
            if not line.strip():
                continue
            record = json.loads(line)
            if record.get("symbol", symbol).upper() != symbol.upper():
                continue
            payload = record.get("raw_payload", record)
            event = json.loads(payload) if isinstance(payload, str) else payload
            if event.get("e") != "depthUpdate":
                continue
            event_time = datetime.fromtimestamp(event["E"] / 1000, tz=UTC)
            if end_time and event_time > end_time.astimezone(UTC):
                ignored += 1
                continue
            previous_id = book.last_update_id
            try:
                book.apply_update(event)
            except RuntimeError as error:
                raise RuntimeError(f"replay failed at line {line_number}: {error}") from error
            if previous_id is not None and event["u"] > previous_id:
                if start_time and event_time < start_time.astimezone(UTC):
                    warmup += 1
                else:
                    applied += 1
            else:
                ignored += 1

    parity = None
    if online_snapshot is not None:
        parity = {
            "update_id_matches": book.last_update_id == online_snapshot.last_update_id,
            "bids_match": book.bids == {
                Decimal(price): Decimal(qty)
                for price, qty in online_snapshot.bids
            },
            "asks_match": book.asks == {
                Decimal(price): Decimal(qty)
                for price, qty in online_snapshot.asks
            },
        }
        parity["matches"] = all(parity.values())
    return {
        "symbol": symbol.upper(),
        "last_update_id": book.last_update_id,
        "snapshot_update_id": book.snapshot_update_id,
        "state": book.state.value,
        "applied_events": applied,
        "warmup_events": warmup,
        "ignored_events": ignored,
        "best_bid": book.best_bid,
        "best_ask": book.best_ask,
        "online_snapshot_parity": parity,
        "order_book": book,
    }
