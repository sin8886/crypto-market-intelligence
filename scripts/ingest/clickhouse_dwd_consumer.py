"""Run the local Kafka-to-ClickHouse DWD consumer."""

from __future__ import annotations

import asyncio
import os

from crypto_platform.clients.clickhouse_dwd_consumer import ClickHouseDwdConsumer
from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import ClickHouseDwdWriter


async def main() -> None:
    endpoint = os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123")
    username = os.getenv("CLICKHOUSE_USER", "crypto")
    password = os.getenv("CLICKHOUSE_PASSWORD", "crypto-local")
    writer = ClickHouseDwdWriter(endpoint, username=username, password=password)
    audit_writer = ClickHouseAnalyticsWriter(
        endpoint, username=username, password=password
    )
    consumer = ClickHouseDwdConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        writer=writer,
        audit_writer=audit_writer,
    )
    await consumer.run()


if __name__ == "__main__":
    asyncio.run(main())
