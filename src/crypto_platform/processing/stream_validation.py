"""Typed validation and bad-record isolation for Kafka market streams."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError

from crypto_platform.schemas.market_data import DwdDepthUpdate, DwdTrade


def validate_market_message(
    value: bytes | str,
    *,
    received_at: datetime | None = None,
) -> dict[str, Any]:
    """Parse a Kafka message and normalize trade/depth fields or raise a reasoned error."""
    try:
        event = json.loads(value)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as error:
        raise ValueError("INVALID_JSON: message is not valid JSON") from error
    if not isinstance(event, dict):
        raise ValueError("INVALID_EVENT_SHAPE: expected a JSON object")
    received_at = received_at or datetime.now(UTC)
    symbol = event.get("s")
    event_type = event.get("e")
    try:
        if event_type == "trade":
            model = DwdTrade(
                symbol=symbol,
                trade_id=event["t"],
                price=event["p"],
                quantity=event["q"],
                trade_time_ms=event["T"],
                exchange_event_time_ms=event["E"],
                buyer_is_market_maker=event["m"],
                received_at=received_at,
            )
        elif event_type == "depthUpdate":
            model = DwdDepthUpdate(
                symbol=symbol,
                first_update_id=event["U"],
                final_update_id=event["u"],
                exchange_event_time_ms=event["E"],
                received_at=received_at,
                bids=tuple(tuple(level) for level in event["b"]),
                asks=tuple(tuple(level) for level in event["a"]),
            )
        else:
            raise ValueError(f"UNSUPPORTED_EVENT_TYPE: {event_type}")
    except ValidationError as error:
        details = "; ".join(
            f"{'.'.join(str(part) for part in item['loc'])}:{item['msg']}"
            for item in error.errors()
        )
        raise ValueError(f"SCHEMA_VALIDATION_FAILED: {details}") from error
    except KeyError as error:
        raise ValueError(f"MISSING_REQUIRED_FIELD: {error.args[0]}") from error
    return model.model_dump(mode="json")


def quarantine_record(
    value: bytes | str,
    error: Exception,
    *,
    topic: str,
    partition: int,
    offset: int,
) -> dict[str, Any]:
    """Build a traceable dead-letter record without dropping source evidence."""
    raw = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value
    reason = str(error)
    return {
        "reason_code": reason.split(":", 1)[0],
        "error": reason,
        "source_topic": topic,
        "source_partition": partition,
        "source_offset": offset,
        "received_at": datetime.now(UTC).isoformat(),
        "raw_payload": raw,
    }
