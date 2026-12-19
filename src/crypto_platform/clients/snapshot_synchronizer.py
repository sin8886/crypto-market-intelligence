
"""Synchronize a local order book with Binance REST and WebSocket data."""

import asyncio
import math
from typing import Any

from crypto_platform.clients.rest_client import BinanceRestClient
from crypto_platform.clients.websocket_client import BinanceWebSocketClient
from crypto_platform.orderbook.book import OrderBook


class SnapshotSynchronizer:
    """Synchronize one symbol's local order book."""

    def __init__(
        self,
        symbol: str,
        rest_client: BinanceRestClient,
        websocket_client: BinanceWebSocketClient,
        order_book: OrderBook,
        buffer_limit: int = 20_000,
        bridge_timeout: float = 10.0,
    ) -> None:
        normalized_symbol = symbol.upper()

        if normalized_symbol not in {"BTCUSDT", "ETHUSDT"}:
            raise ValueError(f"Unsupported symbol: {symbol}")

        if order_book.symbol != normalized_symbol:
            raise ValueError("Order book symbol mismatch")

        if buffer_limit <= 0:
            raise ValueError("buffer_limit must be positive")

        if not math.isfinite(bridge_timeout) or bridge_timeout <= 0:
            raise ValueError("bridge_timeout must be positive")

        self.symbol = normalized_symbol
        self.rest_client = rest_client
        self.websocket_client = websocket_client
        self.order_book = order_book
        self.bridge_timeout = bridge_timeout

        self._buffer: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=buffer_limit
        )
        self._receiver_task: asyncio.Task[None] | None = None
        self._buffer_overflow = False
        self._synchronized = False

    async def synchronize(self, snapshot_limit: int = 100) -> OrderBook:
        """Connect, buffer depth events, and synchronize from a snapshot."""

        if self._receiver_task is not None:
            raise RuntimeError("Synchronizer has already been started")

        await self.websocket_client.connect()
        self._receiver_task = asyncio.create_task(self._receive_depth_events())

        try:
            snapshot = await self.rest_client.get_depth_snapshot(
                self.symbol,
                limit=snapshot_limit,
            )

            # The bridge timeout starts after the REST snapshot is received.
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self.bridge_timeout

            while True:
                event = await self._next_buffered_event(deadline=deadline)

                # Discard events that are already included in the snapshot.
                if event["u"] <= snapshot.last_update_id:
                    continue

                # The first usable event must bridge the snapshot sequence.
                if not (
                    event["U"]
                    <= snapshot.last_update_id + 1
                    <= event["u"]
                ):
                    self._raise_if_receiver_failed()
                    continue

                self.order_book.load_snapshot(snapshot)

                try:
                    self.order_book.apply_update(event)
                except Exception:
                    self.order_book.invalidate()
                    raise

                self._synchronized = True
                return self.order_book

        except Exception:
            self._synchronized = False
            self.order_book.invalidate()

            try:
                await self.close()
            except Exception:
                pass

            raise

    async def resynchronize(self, snapshot_limit: int = 100) -> OrderBook:
        """Discard buffered state and rebuild from a fresh REST snapshot."""
        if self._receiver_task is not None:
            await self.close()
        while not self._buffer.empty():
            try:
                self._buffer.get_nowait()
                self._buffer.task_done()
            except asyncio.QueueEmpty:
                break
        self._buffer_overflow = False
        self._synchronized = False
        self.order_book.invalidate()
        return await self.synchronize(snapshot_limit=snapshot_limit)

    async def process_next_update(self) -> None:
        """Apply the next buffered depth event to the synchronized book."""

        if not self._synchronized:
            raise RuntimeError("Order book is not synchronized")

        try:
            event = await self._next_buffered_event()
            self.order_book.apply_update(event)
        except Exception:
            self._synchronized = False
            self.order_book.invalidate()
            raise

    async def _receive_depth_events(self) -> None:
        """Continuously receive messages and buffer only depth events."""

        try:
            while True:
                message = await self.websocket_client.receive()

                if message.symbol != self.symbol:
                    continue

                if message.event_type != "depthUpdate":
                    continue

                try:
                    self._buffer.put_nowait(message.data)
                except asyncio.QueueFull:
                    self._buffer_overflow = True
                    return

        except asyncio.CancelledError:
            raise
        except Exception:
            raise

    async def _next_buffered_event(
        self,
        deadline: float | None = None,
    ) -> dict[str, Any]:
        """Read a buffered event while monitoring receiver failures."""

        loop = asyncio.get_running_loop()

        while True:
            if self._buffer_overflow:
                raise RuntimeError("Depth event buffer overflow")

            self._raise_if_receiver_failed()

            timeout = 0.5

            if deadline is not None:
                remaining = deadline - loop.time()

                if remaining <= 0:
                    raise TimeoutError("Snapshot bridge timed out")

                timeout = min(timeout, remaining)

            try:
                event = await asyncio.wait_for(
                    self._buffer.get(),
                    timeout=timeout,
                )
            except TimeoutError:
                if deadline is not None and loop.time() >= deadline:
                    raise TimeoutError("Snapshot bridge timed out")
                continue

            if self._buffer_overflow:
                raise RuntimeError("Depth event buffer overflow")

            return event

    def _raise_if_receiver_failed(self) -> None:
        """Propagate an unexpected receiver task failure."""

        if self._buffer_overflow:
            raise RuntimeError("Depth event buffer overflow")

        task = self._receiver_task
        if task is None or not task.done():
            return

        if task.cancelled():
            raise RuntimeError("WebSocket receiver was cancelled")

        exception = task.exception()
        if exception is not None:
            raise RuntimeError("WebSocket receiver failed") from exception

        raise RuntimeError("WebSocket receiver stopped unexpectedly")

    async def close(self) -> None:
        """Stop the receiver and close the WebSocket connection."""

        task = self._receiver_task
        self._receiver_task = None

        if task is not None:
            if not task.done():
                task.cancel()

            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        try:
            await self.websocket_client.close()
        finally:
            self._synchronized = False
            self.order_book.invalidate()
