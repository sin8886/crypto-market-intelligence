from datetime import UTC, datetime, timedelta, timezone

import pytest

from crypto_platform.schemas.market_data import (
    DWD_SCHEMA_VERSION,
    PARQUET_SCHEMA,
    RAW_SCHEMA_VERSION,
    DwdDepthUpdate,
    DwdTrade,
    RawMarketRecord,
    depth_update_from_raw,
    trade_from_raw,
)


def test_raw_record_preserves_payload_and_normalizes_receive_time():
    event_time = datetime(2026, 12, 19, 12, tzinfo=timezone(timedelta(hours=8)))
    payload = '{"p":"123.4500","q":"0.0100"}'
    record = RawMarketRecord(
        symbol="BTCUSDT",
        event_type="trade",
        received_at=event_time,
        raw_payload=payload,
        unknown_field="retained",
    )
    assert record.schema_version == RAW_SCHEMA_VERSION
    assert record.received_at.utcoffset() == timedelta(0)
    assert record.raw_payload == payload
    assert record.unknown_field == "retained"


def test_trade_mapping_keeps_exact_numeric_strings():
    trade = trade_from_raw(
        "BTCUSDT",
        {"t": 42, "p": "123.4500", "q": "0.0100", "T": 10, "E": 11, "m": True},
        datetime(2026, 12, 19, tzinfo=UTC),
    )
    assert trade.schema_version == DWD_SCHEMA_VERSION
    assert trade.price == "123.4500"
    assert trade.quantity == "0.0100"
    assert trade.trade_id == 42


def test_depth_mapping_retains_update_ids_and_string_levels():
    depth = depth_update_from_raw(
        "ETHUSDT",
        {"U": 100, "u": 102, "E": 20, "b": [["10.00", "2.0"]], "a": []},
        datetime(2026, 12, 19, tzinfo=UTC),
    )
    assert isinstance(depth, DwdDepthUpdate)
    assert depth.first_update_id == 100
    assert depth.final_update_id == 102
    assert depth.bids == (("10.00", "2.0"),)


def test_parquet_contract_keeps_exact_numeric_values_as_strings():
    assert PARQUET_SCHEMA["price"] == {"type": "string", "nullable": True}
    assert PARQUET_SCHEMA["received_at"]["type"] == "timestamp[us, UTC]"
    assert PARQUET_SCHEMA["exchange_event_time_ms"]["type"] == "int64"


def test_rejects_naive_receive_time_and_inverted_depth_ids():
    with pytest.raises(ValueError, match="timezone-aware"):
        DwdTrade(
            symbol="BTCUSDT", trade_id=1, price="1", quantity="1",
            trade_time_ms=1, exchange_event_time_ms=1,
            buyer_is_market_maker=False, received_at=datetime(2026, 1, 1),
        )
    with pytest.raises(ValueError, match="final_update_id"):
        DwdDepthUpdate(
            symbol="BTCUSDT", first_update_id=10, final_update_id=9,
            exchange_event_time_ms=1, received_at=datetime.now(UTC),
            bids=(), asks=(),
        )
