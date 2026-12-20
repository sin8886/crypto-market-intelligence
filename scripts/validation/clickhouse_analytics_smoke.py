"""Write a DWS/ADS sample and assert row and aggregate reconciliation."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime

from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import KafkaSourcePosition


def main() -> None:
    now = datetime.now(UTC).isoformat(timespec="milliseconds")
    start_ms = int(time.time() * 1000)
    start = datetime.fromtimestamp(start_ms / 1000, UTC).isoformat(timespec="milliseconds")
    end = datetime.fromtimestamp((start_ms + 10_000) / 1000, UTC).isoformat(
        timespec="milliseconds"
    )
    event = {
        "window_type": "event_time",
        "symbol": "DAY33TEST",
        "window_start": start,
        "window_end": end,
        "trade_count": 7,
        "base_quantity": "0.12345678901234567890123456789012345678",
        "quote_volume": "12.345678901234567890123456789012345678",
        "buy_aggressor_quantity": "0.10000000000000000000000000000000000000",
        "sell_aggressor_quantity": "0.02345678901234567890123456789012345678",
        "delta_quantity": "0.07654321098765432109876543210987654322",
        "cvd": "-0.00000000000000000000000000000000000001",
        "received_at": now,
    }
    source = KafkaSourcePosition("day33.validation", 0, start_ms)
    with ClickHouseAnalyticsWriter(
        os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123"),
        username=os.getenv("CLICKHOUSE_USER", "crypto"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
    ) as writer:
        writer.insert_trade_aggregates([(event, source)])
        result = writer.reconcile_trade_windows()
        if not result["matches"]:
            raise AssertionError(f"DWS/ADS aggregate reconciliation failed: {result}")
    print(
        "DWS/ADS reconciliation passed: "
        f"rows={result['dws']['rows']}, trades={result['dws']['trades']}, "
        f"base_quantity={result['dws']['base_quantity']}"
    )


if __name__ == "__main__":
    main()
