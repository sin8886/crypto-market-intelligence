"""Collect Binance public Spot streams and preserve events in Kafka RAW topics."""

from __future__ import annotations

import asyncio
import logging
import os
from collections import Counter

from crypto_platform.clients.kafka_producer import MarketDataProducer
from crypto_platform.clients.websocket_client import BinanceWebSocketClient

logger = logging.getLogger("market-collector")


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
    stream_types = ("depth@100ms", "trade", "bookTicker", "kline_1m")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    counts: Counter[str] = Counter()
    producer = MarketDataProducer(bootstrap_servers)
    client = BinanceWebSocketClient(symbols=symbols, stream_types=stream_types)
    await producer.start()
    logger.info(
        "collector_started symbols=%s streams=%s bootstrap_servers=%s",
        ",".join(symbols),
        ",".join(stream_types),
        bootstrap_servers,
    )
    try:
        async for message in client.iter_forever():
            metadata = await producer.send(message.data)
            topic = getattr(metadata, "topic", "unknown")
            counts[topic] += 1
            if sum(counts.values()) % 1000 == 0:
                logger.info("events_published=%d topics=%s", sum(counts.values()), dict(counts))
    finally:
        await client.close()
        await producer.close()
        logger.info(
            "collector_stopped events_published=%d topics=%s",
            sum(counts.values()),
            dict(counts),
        )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
