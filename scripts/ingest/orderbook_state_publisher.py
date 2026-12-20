"""Synchronize Binance order books and publish versioned Kafka state snapshots."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable

from crypto_platform.clients.kafka_producer import MarketDataProducer
from crypto_platform.clients.rest_client import BinanceRestClient
from crypto_platform.clients.snapshot_synchronizer import SnapshotSynchronizer
from crypto_platform.clients.websocket_client import BinanceWebSocketClient
from crypto_platform.orderbook.book import OrderBook
from crypto_platform.orderbook.publisher import OrderBookSnapshot, make_snapshot

logger = logging.getLogger("orderbook-state-publisher")


async def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    symbols = tuple(
        symbol.strip().upper()
        for symbol in os.getenv("MARKET_SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
        if symbol.strip()
    )
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    interval = float(os.getenv("BOOK_PUBLISH_INTERVAL_SECONDS", "1"))
    stop = asyncio.Event()
    producer = MarketDataProducer(bootstrap_servers)
    await producer.start()

    async def publish(snapshot: OrderBookSnapshot) -> None:
        await producer.send(
            {
                "event_type": "book.state",
                "symbol": snapshot.symbol,
                "update_id": snapshot.update_id,
                "version": snapshot.version,
                "generated_at": snapshot.generated_at.isoformat(timespec="milliseconds"),
                "state": snapshot.state.value,
                "bids": snapshot.bids,
                "asks": snapshot.asks,
            }
        )

    try:
        async with BinanceRestClient() as rest_client:
            await asyncio.gather(
                *(
                    _run_symbol(symbol, rest_client, publish, stop, interval)
                    for symbol in symbols
                )
            )
    finally:
        await producer.close()


async def _run_symbol(
    symbol: str,
    rest_client: BinanceRestClient,
    publish: Callable[[OrderBookSnapshot], Awaitable[None]],
    stop: asyncio.Event,
    interval: float,
) -> None:
    websocket_client = BinanceWebSocketClient(
        symbols=(symbol,), stream_types=("depth@100ms",)
    )
    book = OrderBook(symbol)
    synchronizer = SnapshotSynchronizer(symbol, rest_client, websocket_client, book)
    version = 0
    while not stop.is_set():
        try:
            await synchronizer.synchronize()
            logger.info("book_synchronized symbol=%s update_id=%s", symbol, book.last_update_id)
            version_state = [version]

            async def publish_periodically() -> None:
                while not stop.is_set():
                    await publish(make_snapshot(book, version_state[0]))
                    version_state[0] += 1
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=interval)
                    except TimeoutError:
                        continue

            publish_task = asyncio.create_task(publish_periodically())
            try:
                while not stop.is_set():
                    await synchronizer.process_next_update()
            finally:
                publish_task.cancel()
                await asyncio.gather(publish_task, return_exceptions=True)
                version = version_state[0]
                await synchronizer.close()
        except asyncio.CancelledError:
            await synchronizer.close()
            raise
        except Exception:
            logger.exception("book_resynchronization_required symbol=%s", symbol)
            await synchronizer.close()
            try:
                await asyncio.wait_for(stop.wait(), timeout=2)
            except TimeoutError:
                continue


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
