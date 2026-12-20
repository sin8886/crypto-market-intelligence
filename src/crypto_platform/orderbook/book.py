
"""Local Binance Spot Level 2 order book."""

from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation, localcontext
from enum import StrEnum
from typing import Any


class OrderBookState(StrEnum):
    """Lifecycle states for the local order book."""

    EMPTY = "empty"
    SYNCHRONIZED = "synchronized"
    INVALID = "invalid"


@dataclass(slots=True)
class OrderBook:
    """Maintain a local Level 2 order book."""

    symbol: str
    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    snapshot_update_id: int | None = None
    last_update_id: int | None = None
    state: OrderBookState = OrderBookState.EMPTY

    @property
    def is_synchronized(self) -> bool:
        """Compatibility property exposing whether the book can accept updates."""
        return self.state is OrderBookState.SYNCHRONIZED

    def invalidate(self) -> None:
        """Mark the local state unusable until a fresh snapshot is loaded."""
        self.state = OrderBookState.INVALID

    def load_snapshot(self, snapshot: Any) -> None:
        """Initialize the order book from a REST depth snapshot."""

        if snapshot.symbol != self.symbol:
            raise ValueError(
                f"Snapshot symbol mismatch: "
                f"expected {self.symbol}, got {snapshot.symbol}"
            )

        bids = self._parse_levels(snapshot.bids, "bids")
        asks = self._parse_levels(snapshot.asks, "asks")

        self.bids = bids
        self.asks = asks
        self.snapshot_update_id = snapshot.last_update_id
        self.last_update_id = snapshot.last_update_id
        self.state = OrderBookState.SYNCHRONIZED

    def apply_update(self, event: dict[str, Any]) -> None:
        """Validate and atomically apply one Binance depth update."""

        if not self.is_synchronized or self.last_update_id is None:
            raise RuntimeError("Order book is not synchronized")

        if event.get("s") != self.symbol:
            raise ValueError("Depth update symbol mismatch")

        first_update_id = event.get("U")
        final_update_id = event.get("u")

        if (
            isinstance(first_update_id, bool)
            or not isinstance(first_update_id, int)
            or isinstance(final_update_id, bool)
            or not isinstance(final_update_id, int)
            or first_update_id < 0
            or final_update_id < first_update_id
        ):
            raise ValueError("Invalid depth update IDs")

        if final_update_id <= self.last_update_id:
            return

        if first_update_id > self.last_update_id + 1:
            self.invalidate()
            raise RuntimeError("Depth update sequence gap detected")

        # Validate both sides before modifying either side.
        bid_updates = self._parse_update_levels(
            event.get("b"), "bids"
        )
        ask_updates = self._parse_update_levels(
            event.get("a"), "asks"
        )

        # Apply only after all event data has passed validation.
        self._apply_parsed_levels(bid_updates, self.bids)
        self._apply_parsed_levels(ask_updates, self.asks)
        self.last_update_id = final_update_id

    @staticmethod
    def _parse_levels(
        levels: Any,
        field_name: str,
    ) -> dict[Decimal, Decimal]:
        if not isinstance(levels, tuple):
            raise ValueError(f"Snapshot {field_name} must be a tuple")

        result: dict[Decimal, Decimal] = {}

        for level in levels:
            if (
                not isinstance(level, (tuple, list))
                or len(level) != 2
                or not all(isinstance(value, str) for value in level)
            ):
                raise ValueError(f"Invalid snapshot entry in {field_name}")

            try:
                price = Decimal(level[0])
                quantity = Decimal(level[1])
            except InvalidOperation as exc:
                raise ValueError(
                    f"Invalid decimal in snapshot {field_name}"
                ) from exc

            if (
                not price.is_finite()
                or not quantity.is_finite()
                or price <= 0
                or quantity < 0
            ):
                raise ValueError(
                    f"Invalid {field_name} price or quantity"
                )

            if quantity > 0:
                result[price] = quantity

        return result

    @staticmethod
    def _parse_update_levels(
        levels: Any,
        field_name: str,
    ) -> list[tuple[Decimal, Decimal]]:
        if not isinstance(levels, list):
            raise ValueError(f"Depth update {field_name} must be a list")

        parsed: list[tuple[Decimal, Decimal]] = []

        for index, level in enumerate(levels):
            if (
                not isinstance(level, list)
                or len(level) != 2
                or not all(isinstance(value, str) for value in level)
            ):
                raise ValueError(
                    f"Invalid depth update in {field_name}[{index}]"
                )

            try:
                price = Decimal(level[0])
                quantity = Decimal(level[1])
            except InvalidOperation as exc:
                raise ValueError(
                    f"Invalid decimal in {field_name}[{index}]"
                ) from exc

            if (
                not price.is_finite()
                or not quantity.is_finite()
                or price <= 0
                or quantity < 0
            ):
                raise ValueError(
                    f"Invalid {field_name} price or quantity"
                )

            parsed.append((price, quantity))

        return parsed

    @staticmethod
    def _apply_parsed_levels(
        updates: list[tuple[Decimal, Decimal]],
        book_side: dict[Decimal, Decimal],
    ) -> None:
        for price, quantity in updates:
            if quantity == 0:
                book_side.pop(price, None)
            else:
                book_side[price] = quantity

    @property
    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        """Return the highest bid price and quantity."""

        if not self.bids:
            return None

        price = max(self.bids)
        return price, self.bids[price]

    @property
    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        """Return the lowest ask price and quantity."""

        if not self.asks:
            return None

        price = min(self.asks)
        return price, self.asks[price]

    @property
    def spread(self) -> Decimal | None:
        """Best ask minus best bid, or None when either side is empty."""
        bid, ask = self.best_bid, self.best_ask
        if bid is None or ask is None:
            return None
        with localcontext() as context:
            context.prec = 80
            return ask[0] - bid[0]

    @property
    def mid_price(self) -> Decimal | None:
        """Arithmetic midpoint of the best bid and ask."""
        bid, ask = self.best_bid, self.best_ask
        if bid is None or ask is None:
            return None
        with localcontext() as context:
            context.prec = 80
            return _fit_storage_scale((bid[0] + ask[0]) / Decimal(2))

    def depth(self, levels: int | None = None) -> tuple[Decimal, Decimal]:
        """Return bid and ask quantity depth across the requested top levels."""
        if levels is not None and levels <= 0:
            raise ValueError("levels must be positive")
        bid_prices = sorted(self.bids, reverse=True)
        ask_prices = sorted(self.asks)
        if levels is not None:
            bid_prices = bid_prices[:levels]
            ask_prices = ask_prices[:levels]
        with localcontext() as context:
            context.prec = 80
            return (
                sum((self.bids[price] for price in bid_prices), Decimal(0)),
                sum((self.asks[price] for price in ask_prices), Decimal(0)),
            )

    def depth_imbalance(self, levels: int | None = None) -> Decimal | None:
        """Normalized bid/ask depth imbalance in [-1, 1]."""
        bid_depth, ask_depth = self.depth(levels)
        with localcontext() as context:
            context.prec = 80
            total = bid_depth + ask_depth
            if total == 0:
                return None
            difference = bid_depth - ask_depth
        with localcontext() as context:
            context.prec = 34
            return _fit_storage_scale(difference / total)

    @property
    def microprice(self) -> Decimal | None:
        """Quantity-weighted BBO price, or None for empty/zero-size BBO."""
        bid, ask = self.best_bid, self.best_ask
        if bid is None or ask is None or (bid[1] == 0 and ask[1] == 0):
            return None
        with localcontext() as context:
            context.prec = 160
            numerator = ask[0] * bid[1] + bid[0] * ask[1]
            denominator = bid[1] + ask[1]
        with localcontext() as context:
            context.prec = 34
            return _fit_storage_scale(numerator / denominator)


def _fit_storage_scale(value: Decimal) -> Decimal:
    if value.as_tuple().exponent < -38:
        with localcontext() as context:
            context.prec = 80
            return value.quantize(Decimal("1e-38"), rounding=ROUND_HALF_EVEN)
    return value
