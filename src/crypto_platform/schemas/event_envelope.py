from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SCHEMA_VERSION = "1.0.0"


class EventEnvelope(BaseModel):
    """Unified event contract for Binance Spot market data."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        validate_assignment=True,
    )

    event_id: UUID = Field(default_factory=uuid4)

    exchange: Literal["binance"] = "binance"
    market_type: Literal["spot"] = "spot"

    symbol: Literal["BTCUSDT", "ETHUSDT"]
    event_type: Literal["depthUpdate", "trade"]

    exchange_event_time: datetime
    trade_time: datetime | None = None
    received_at: datetime

    connection_id: UUID
    session_id: UUID
    collector_instance_id: UUID

    schema_version: Literal["1.0.0"] = SCHEMA_VERSION

    raw_payload: str

    @field_validator(
        "exchange_event_time",
        "trade_time",
        "received_at",
    )
    @classmethod
    def normalize_datetime_to_utc(
        cls,
        value: datetime | None,
    ) -> datetime | None:
        if value is None:
            return None

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Datetime must be timezone-aware")

        return value.astimezone(UTC)

    @field_validator("raw_payload")
    @classmethod
    def validate_raw_payload(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("raw_payload must not be empty")

        try:
            payload: Any = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError("raw_payload must contain valid JSON") from exc

        if not isinstance(payload, dict):
            raise ValueError("raw_payload must contain a JSON object")

        return value

    @model_validator(mode="after")
    def validate_event_times(self) -> EventEnvelope:
        if self.event_type == "trade" and self.trade_time is None:
            raise ValueError("trade_time is required for trade events")

        if self.event_type == "depthUpdate" and self.trade_time is not None:
            raise ValueError("trade_time must be None for depthUpdate events")

        return self
