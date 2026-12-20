import json
from datetime import UTC, datetime

import httpx
import pytest

from crypto_platform.orderbook.book import OrderBookState
from crypto_platform.orderbook.publisher import OrderBookSnapshot
from crypto_platform.schemas.market_data import DwdDepthUpdate, DwdTrade
from crypto_platform.storage.clickhouse_dwd import (
    ClickHouseDwdWriter,
    KafkaSourcePosition,
)


def source(offset=7):
    return KafkaSourcePosition("market.trade.raw", 1, offset)


def trade(price="123.4500", quantity="0.0100", trade_id=42):
    return DwdTrade(
        symbol="BTCUSDT",
        trade_id=trade_id,
        price=price,
        quantity=quantity,
        trade_time_ms=1_797_740_000_123,
        exchange_event_time_ms=1_797_740_000_456,
        buyer_is_market_maker=False,
        received_at=datetime(2026, 12, 20, tzinfo=UTC),
    )


def test_trade_batch_keeps_decimal_lexemes_and_source_coordinates():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, text="")

    writer = ClickHouseDwdWriter(transport=httpx.MockTransport(handler))
    exact_price = "0.12345678901234567890123456789012345678"
    exact_quantity = "0.00000000000000000012345678901234567890"
    assert writer.insert_trades(
        [
            (trade(exact_price, exact_quantity), source(9)),
            (trade("123.45", "0.01", trade_id=43), source(10)),
        ]
    ) == 2
    writer.close()

    request = requests[0]
    assert request.url.params["query"] == "INSERT INTO market_dwd.trade_events FORMAT JSONEachRow"
    assert request.url.params["input_format_json_read_numbers_as_strings"] == "1"
    rows = [json.loads(line) for line in request.content.splitlines()]
    assert len(rows) == 2
    row = rows[0]
    assert row["price"] == exact_price
    assert row["quantity"] == exact_quantity
    assert row["source_topic"] == "market.trade.raw"
    assert row["source_partition"] == 1
    assert row["source_offset"] == 9


def test_depth_batch_flattens_bid_and_ask_updates():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, text="")

    update = DwdDepthUpdate(
        symbol="ETHUSDT",
        first_update_id=10,
        final_update_id=11,
        exchange_event_time_ms=1_797_740_000_456,
        received_at=datetime(2026, 12, 20, tzinfo=UTC),
        bids=(("10.0000", "2.5000"),),
        asks=(("10.0100", "0"),),
    )
    writer = ClickHouseDwdWriter(transport=httpx.MockTransport(handler))
    assert writer.insert_depth_updates([(update, source())]) == 2
    writer.close()

    rows = [json.loads(line) for line in requests[0].content.splitlines()]
    assert [row["side"] for row in rows] == ["bid", "ask"]
    assert [row["quantity"] for row in rows] == ["2.5000", "0"]
    assert [row["level_index"] for row in rows] == [0, 0]


def test_book_snapshot_batch_keeps_level_order_and_state():
    captured = []

    def handler(request):
        captured.append(request)
        return httpx.Response(200, text="")

    snapshot = OrderBookSnapshot(
        symbol="BTCUSDT",
        update_id=101,
        version=3,
        generated_at=datetime(2026, 12, 20, tzinfo=UTC),
        state=OrderBookState.SYNCHRONIZED,
        bids=(("100.00", "2.00"), ("99.00", "3.00")),
        asks=(("101.00", "1.00"),),
    )
    writer = ClickHouseDwdWriter(transport=httpx.MockTransport(handler))
    assert writer.insert_book_snapshots([(snapshot, source())]) == 1
    writer.close()

    row = json.loads(captured[0].content)
    assert row["state"] == "synchronized"
    assert row["bids"] == [["100.00", "2.00"], ["99.00", "3.00"]]
    assert row["asks"] == [["101.00", "1.00"]]
    assert row["source_offset"] == 7


def test_writer_rejects_precision_that_decimal256_cannot_represent():
    writer = ClickHouseDwdWriter(transport=httpx.MockTransport(lambda request: httpx.Response(200)))
    with pytest.raises(ValueError, match="scale 38"):
        writer.insert_trades([(trade("0." + "1" * 39), source())])
    writer.close()


def test_empty_batch_does_not_send_request():
    def unexpected_request(request):
        raise AssertionError(f"unexpected request: {request.url}")

    writer = ClickHouseDwdWriter(transport=httpx.MockTransport(unexpected_request))
    assert writer.insert_trades([]) == 0
    assert writer.insert_depth_updates([]) == 0
    assert writer.insert_book_snapshots([]) == 0
    writer.close()
