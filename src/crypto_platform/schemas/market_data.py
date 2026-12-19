"""Versioned RAW and DWD contracts for Binance Spot market data."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

RAW_SCHEMA_VERSION = "1.0.0"
DWD_SCHEMA_VERSION = "1.0.0"
PARQUET_SCHEMA_VERSION = "1.0.0"


class RawMarketRecord(BaseModel):
    """Immutable raw event envelope preserving original JSON and numeric text."""

    model_config = ConfigDict(extra="allow", frozen=True)

    schema_version: Literal["1.0.0"] = RAW_SCHEMA_VERSION
    exchange: Literal["binance"] = "binance"
    market_type: Literal["spot"] = "spot"
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    event_type: Literal["depthUpdate", "trade", "bookTicker", "kline"]
    received_at: datetime
    raw_payload: str
    connection_id: UUID | None = None
    session_id: UUID | None = None

    @field_validator("received_at")
    @classmethod
    def require_aware_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("received_at must be timezone-aware")
        return value.astimezone(UTC)


class DwdDepthUpdate(BaseModel):
    """Validated depth update; price and quantity remain exact strings."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["1.0.0"] = DWD_SCHEMA_VERSION
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    first_update_id: int = Field(ge=0)
    final_update_id: int = Field(ge=0)
    exchange_event_time_ms: int = Field(ge=0)
    received_at: datetime
    bids: tuple[tuple[str, str], ...]
    asks: tuple[tuple[str, str], ...]

    @field_validator("received_at")
    @classmethod
    def require_aware_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("received_at must be timezone-aware")
        return value.astimezone(UTC)

    @field_validator("bids", "asks")
    @classmethod
    def validate_levels(cls, value: tuple[tuple[str, str], ...]):
        for price, quantity in value:
            if not price or not quantity:
                raise ValueError("price and quantity must be nonempty strings")
        return value

    @field_validator("final_update_id")
    @classmethod
    def validate_id_order(cls, value: int, info):
        first = info.data.get("first_update_id")
        if first is not None and value < first:
            raise ValueError("final_update_id must be >= first_update_id")
        return value


class DwdTrade(BaseModel):
    """Normalized trade with original price and quantity precision retained."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["1.0.0"] = DWD_SCHEMA_VERSION
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    trade_id: int = Field(ge=0)
    price: str
    quantity: str
    trade_time_ms: int = Field(ge=0)
    exchange_event_time_ms: int = Field(ge=0)
    buyer_is_market_maker: bool
    received_at: datetime

    @field_validator("price", "quantity")
    @classmethod
    def require_exact_numeric_string(cls, value: str) -> str:
        if not value:
            raise ValueError("price and quantity must be nonempty strings")
        return value

    @field_validator("received_at")
    @classmethod
    def require_aware_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("received_at must be timezone-aware")
        return value.astimezone(UTC)


# Stable Arrow-compatible logical schema contract. Monetary values stay UTF-8
# strings so ingestion and archives never silently round binary floating point.
PARQUET_SCHEMA: dict[str, dict[str, str]] = {
    "schema_version": {"type": "string", "nullable": False},
    "symbol": {"type": "string", "nullable": False},
    "event_type": {"type": "string", "nullable": False},
    "exchange_event_time_ms": {"type": "int64", "nullable": False},
    "received_at": {"type": "timestamp[us, UTC]", "nullable": False},
    "trade_id": {"type": "int64", "nullable": True},
    "price": {"type": "string", "nullable": True},
    "quantity": {"type": "string", "nullable": True},
    "raw_payload": {"type": "string", "nullable": False},
}


def depth_update_from_raw(
    symbol: str,
    event: dict[str, Any],
    received_at: datetime,
) -> DwdDepthUpdate:
    """Map Binance depth event fields into the versioned DWD contract."""
    return DwdDepthUpdate(
        symbol=symbol,
        first_update_id=event["U"],
        final_update_id=event["u"],
        exchange_event_time_ms=event["E"],
        received_at=received_at,
        bids=tuple(tuple(level) for level in event["b"]),
        asks=tuple(tuple(level) for level in event["a"]),
    )


def trade_from_raw(
    symbol: str,
    event: dict[str, Any],
    received_at: datetime,
) -> DwdTrade:
    """Map Binance trade event fields into the versioned DWD contract."""
    return DwdTrade(
        symbol=symbol,
        trade_id=event["t"],
        price=event["p"],
        quantity=event["q"],
        trade_time_ms=event["T"],
        exchange_event_time_ms=event["E"],
        buyer_is_market_maker=event["m"],
        received_at=received_at,
    )
