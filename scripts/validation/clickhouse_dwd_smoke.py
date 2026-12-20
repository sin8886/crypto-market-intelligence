"""Write and query exact-precision DWD batches against local ClickHouse."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime

from crypto_platform.orderbook.book import OrderBookState
from crypto_platform.orderbook.publisher import OrderBookSnapshot
from crypto_platform.schemas.market_data import DwdDepthUpdate, DwdTrade
from crypto_platform.storage.clickhouse_dwd import (
    ClickHouseDwdWriter,
    KafkaSourcePosition,
)


def main() -> None:
    now_ms = time.time_ns() // 1_000_000
    now = datetime.now(UTC)
    trade_id = now_ms
    price = "0.12345678901234567890123456789012345678"
    quantity = "0.00000000000000000012345678901234567890"
    source = KafkaSourcePosition("day32.smoke", 0, trade_id)
    trade = DwdTrade(
        symbol="BTCUSDT",
        trade_id=trade_id,
        price=price,
        quantity=quantity,
        trade_time_ms=now_ms,
        exchange_event_time_ms=now_ms,
        buyer_is_market_maker=False,
        received_at=now,
    )
    depth = DwdDepthUpdate(
        symbol="BTCUSDT",
        first_update_id=trade_id,
        final_update_id=trade_id,
        exchange_event_time_ms=now_ms,
        received_at=now,
        bids=((price, quantity),),
        asks=(("0.12345678901234567890123456789012345679", "0"),),
    )
    snapshot = OrderBookSnapshot(
        symbol="BTCUSDT",
        update_id=trade_id,
        version=trade_id,
        generated_at=now,
        state=OrderBookState.SYNCHRONIZED,
        bids=((price, quantity),),
        asks=(("0.12345678901234567890123456789012345679", "0.0001"),),
    )

    with ClickHouseDwdWriter(
        os.getenv("CLICKHOUSE_URL", "http://localhost:8123"),
        username=os.getenv("CLICKHOUSE_USER", "crypto"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
    ) as writer:
        writer.insert_trades([(trade, source)])
        writer.insert_depth_updates([(depth, source)])
        writer.insert_book_snapshots([(snapshot, source)])

        trade_precision = writer.query(
            f"SELECT toUInt8(price = toDecimal256('{price}', 38) "
            f"AND quantity = toDecimal256('{quantity}', 38)) "
            + f"FROM market_dwd.trade_events WHERE trade_id = {trade_id} LIMIT 1"
        ).strip()
        depth_count = writer.query(
            "SELECT count() FROM market_dwd.depth_updates "
            f"WHERE final_update_id = {trade_id}"
        ).strip()
        book_precision = writer.query(
            f"SELECT toUInt8(tupleElement(arrayElement(bids, 1), 1) "
            f"= toDecimal256('{price}', 38) AND "
            f"tupleElement(arrayElement(bids, 1), 2) = toDecimal256('{quantity}', 38)) "
            + f"FROM market_dwd.book_snapshots WHERE version = {trade_id} LIMIT 1"
        ).strip()

    if trade_precision != "1" or depth_count != "2" or book_precision != "1":
        raise SystemExit(
            f"DWD smoke check failed: trade={trade_precision}, "
            f"depth_rows={depth_count}, book={book_precision}"
        )
    print(
        f"DWD batch write/query passed: trade={trade_id}, depth_rows={depth_count}, "
        "decimal_precision=exact"
    )


if __name__ == "__main__":
    main()
