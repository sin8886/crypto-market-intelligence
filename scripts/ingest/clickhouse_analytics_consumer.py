"""Run the local Kafka-to-ClickHouse DWS/ADS consumer."""

from __future__ import annotations

import asyncio
import os

from crypto_platform.clients.clickhouse_analytics_consumer import ClickHouseAnalyticsConsumer
from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter


async def main() -> None:
    writer = ClickHouseAnalyticsWriter(
        os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123"),
        username=os.getenv("CLICKHOUSE_USER", "crypto"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
    )
    consumer = ClickHouseAnalyticsConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        writer=writer,
    )
    await consumer.run()


if __name__ == "__main__":
    asyncio.run(main())
