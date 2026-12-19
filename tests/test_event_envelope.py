import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from crypto_platform.schemas.event_envelope import EventEnvelope


@pytest.fixture
def valid_event_data() -> dict:
    return {
        "symbol": "BTCUSDT",
        "event_type": "trade",
        "exchange_event_time": datetime(2026, 12, 19, 5, 0, tzinfo=UTC),
        "trade_time": datetime(2026, 12, 19, 5, 0, tzinfo=UTC),
        "received_at": datetime(2026, 12, 19, 5, 0, 1, tzinfo=UTC),
        "connection_id": uuid4(),
        "session_id": uuid4(),
        "collector_instance_id": uuid4(),
        "raw_payload": json.dumps(
            {
                "stream": "btcusdt@trade",
                "data": {
                    "e": "trade",
                    "s": "BTCUSDT",
                    "p": "90000.00",
                    "q": "0.001",
                },
            }
        ),
    }


def test_valid_trade_event(valid_event_data: dict) -> None:
    event = EventEnvelope(**valid_event_data)

    assert event.exchange == "binance"
    assert event.market_type == "spot"
    assert event.symbol == "BTCUSDT"
    assert event.event_type == "trade"
    assert event.trade_time is not None
    assert isinstance(event.event_id, UUID)


def test_event_id_is_generated_automatically(valid_event_data: dict) -> None:
    event = EventEnvelope(**valid_event_data)

    assert isinstance(event.event_id, UUID)


def test_datetime_is_normalized_to_utc(valid_event_data: dict) -> None:
    valid_event_data["received_at"] = datetime(
        2026,
        12,
        19,
        13,
        0,
        tzinfo=timezone(timedelta(hours=8)),
    )

    event = EventEnvelope(**valid_event_data)

    assert event.received_at.hour == 5
    assert event.received_at.utcoffset() == timedelta(0)
    assert event.received_at.tzinfo == UTC


def test_naive_datetime_is_rejected(valid_event_data: dict) -> None:
    valid_event_data["received_at"] = datetime(2026, 12, 19, 5, 0)

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_trade_event_requires_trade_time(valid_event_data: dict) -> None:
    valid_event_data["trade_time"] = None

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_depth_event_requires_trade_time_to_be_none(
    valid_event_data: dict,
) -> None:
    valid_event_data["event_type"] = "depthUpdate"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_depth_event_accepts_none_trade_time(
    valid_event_data: dict,
) -> None:
    valid_event_data["event_type"] = "depthUpdate"
    valid_event_data["trade_time"] = None

    event = EventEnvelope(**valid_event_data)

    assert event.trade_time is None


def test_unsupported_symbol_is_rejected(valid_event_data: dict) -> None:
    valid_event_data["symbol"] = "BNBUSDT"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_unsupported_event_type_is_rejected(
    valid_event_data: dict,
) -> None:
    valid_event_data["event_type"] = "kline"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_invalid_raw_payload_is_rejected(valid_event_data: dict) -> None:
    valid_event_data["raw_payload"] = "{invalid json"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_empty_raw_payload_is_rejected(valid_event_data: dict) -> None:
    valid_event_data["raw_payload"] = "   "

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_extra_field_is_rejected(valid_event_data: dict) -> None:
    valid_event_data["unexpected_field"] = "unexpected"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_model_is_immutable(valid_event_data: dict) -> None:
    event = EventEnvelope(**valid_event_data)

    with pytest.raises(ValidationError):
        event.symbol = "ETHUSDT"


def test_schema_version_is_fixed(valid_event_data: dict) -> None:
    valid_event_data["schema_version"] = "2.0.0"

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)


def test_all_event_datetimes_are_normalized_to_utc(
    valid_event_data: dict,
) -> None:
    offset_time = datetime(
        2026,
        12,
        19,
        13,
        0,
        tzinfo=timezone(timedelta(hours=8)),
    )
    valid_event_data["exchange_event_time"] = offset_time
    valid_event_data["trade_time"] = offset_time
    valid_event_data["received_at"] = offset_time

    event = EventEnvelope(**valid_event_data)

    assert event.exchange_event_time.hour == 5
    assert event.trade_time is not None
    assert event.trade_time.hour == 5
    assert event.received_at.hour == 5

    assert event.exchange_event_time.utcoffset() == timedelta(0)
    assert event.trade_time.utcoffset() == timedelta(0)
    assert event.received_at.utcoffset() == timedelta(0)


def test_event_ids_are_unique(valid_event_data: dict) -> None:
    first_event = EventEnvelope(**valid_event_data)
    second_event = EventEnvelope(**valid_event_data)

    assert first_event.event_id != second_event.event_id


def test_raw_payload_json_array_is_rejected(
    valid_event_data: dict,
) -> None:
    valid_event_data["raw_payload"] = json.dumps([1, 2, 3])

    with pytest.raises(ValidationError):
        EventEnvelope(**valid_event_data)
