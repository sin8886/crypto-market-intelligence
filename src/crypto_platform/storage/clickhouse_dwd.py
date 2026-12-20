"""Batch writer for versioned Binance Spot DWD records in ClickHouse."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from crypto_platform.orderbook.publisher import OrderBookSnapshot
from crypto_platform.schemas.market_data import DwdDepthUpdate, DwdTrade

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_DECIMAL_SCALE = 38
_DECIMAL_INTEGER_DIGITS = 38


@dataclass(frozen=True, slots=True)
class KafkaSourcePosition:
    """Kafka coordinates identifying the source record for a DWD batch row."""

    topic: str
    partition: int
    offset: int

    def __post_init__(self) -> None:
        if not self.topic:
            raise ValueError("topic must not be empty")
        if not 0 <= self.partition <= 65_535:
            raise ValueError("partition must fit UInt16")
        if self.offset < 0:
            raise ValueError("offset must be nonnegative")


class ClickHouseDwdWriter:
    """Write typed DWD batches over ClickHouse HTTP JSONEachRow."""

    def __init__(
        self,
        endpoint: str = "http://localhost:8123",
        *,
        username: str = "crypto",
        password: str = "crypto-local",
        database: str = "market_dwd",
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if database != "market_dwd":
            raise ValueError("DWD writer only writes to market_dwd")
        self._client = httpx.Client(
            base_url=endpoint.rstrip("/"),
            auth=(username, password),
            timeout=timeout,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ClickHouseDwdWriter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def insert_trades(
        self,
        records: Iterable[tuple[DwdTrade, KafkaSourcePosition]],
    ) -> int:
        rows = []
        for trade, source in records:
            rows.append(
                {
                    "schema_version": trade.schema_version,
                    "symbol": trade.symbol,
                    "trade_id": trade.trade_id,
                    "price": _decimal_text(trade.price, allow_zero=False),
                    "quantity": _decimal_text(trade.quantity, allow_zero=False),
                    "trade_time": _millis_datetime(trade.trade_time_ms),
                    "exchange_event_time": _millis_datetime(
                        trade.exchange_event_time_ms
                    ),
                    "buyer_is_market_maker": trade.buyer_is_market_maker,
                    "received_at": _datetime_text(trade.received_at),
                    **_source_fields(source),
                }
            )
        return self._insert("trade_events", rows)

    def insert_depth_updates(
        self,
        records: Iterable[tuple[DwdDepthUpdate, KafkaSourcePosition]],
    ) -> int:
        rows = []
        for update, source in records:
            event_time = _millis_datetime(update.exchange_event_time_ms)
            for side, levels in (("bid", update.bids), ("ask", update.asks)):
                for level_index, (price, quantity) in enumerate(levels):
                    if level_index > 65_535:
                        raise ValueError("depth update has more than 65536 levels per side")
                    rows.append(
                        {
                            "schema_version": update.schema_version,
                            "symbol": update.symbol,
                            "first_update_id": update.first_update_id,
                            "final_update_id": update.final_update_id,
                            "side": side,
                            "level_index": level_index,
                            "price": _decimal_text(price, allow_zero=False),
                            "quantity": _decimal_text(quantity, allow_zero=True),
                            "exchange_event_time": event_time,
                            "received_at": _datetime_text(update.received_at),
                            **_source_fields(source),
                        }
                    )
        return self._insert("depth_updates", rows)

    def insert_book_snapshots(
        self,
        records: Iterable[tuple[OrderBookSnapshot, KafkaSourcePosition]],
    ) -> int:
        rows = []
        for snapshot, source in records:
            rows.append(
                {
                    "schema_version": "1.0.0",
                    "symbol": snapshot.symbol,
                    "update_id": snapshot.update_id,
                    "version": snapshot.version,
                    "generated_at": _datetime_text(snapshot.generated_at),
                    "state": snapshot.state.value,
                    "bids": [
                        [
                            _decimal_text(price, allow_zero=False),
                            _decimal_text(quantity, allow_zero=False),
                        ]
                        for price, quantity in snapshot.bids
                    ],
                    "asks": [
                        [
                            _decimal_text(price, allow_zero=False),
                            _decimal_text(quantity, allow_zero=False),
                        ]
                        for price, quantity in snapshot.asks
                    ],
                    "received_at": _datetime_text(snapshot.generated_at),
                    **_source_fields(source),
                }
            )
        return self._insert("book_snapshots", rows)

    def query(self, sql: str) -> str:
        response = self._client.post("/", params={"query": sql})
        response.raise_for_status()
        return response.text

    def _insert(self, table: str, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)
        response = self._client.post(
            "/",
            params={
                "query": f"INSERT INTO market_dwd.{table} FORMAT JSONEachRow",
                "input_format_json_read_numbers_as_strings": "1",
                "date_time_input_format": "best_effort",
            },
            content=body.encode("utf-8"),
            headers={"Content-Type": "application/x-ndjson"},
        )
        response.raise_for_status()
        return len(rows)


def _source_fields(source: KafkaSourcePosition) -> dict[str, Any]:
    return {
        "source_topic": source.topic,
        "source_partition": source.partition,
        "source_offset": source.offset,
    }


def _datetime_text(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("DWD timestamps must be timezone-aware")
    return value.astimezone(UTC).isoformat(timespec="milliseconds")


def _millis_datetime(value: int) -> str:
    return _datetime_text(_EPOCH + timedelta(milliseconds=value))


def _decimal_text(value: str, *, allow_zero: bool) -> str:
    try:
        decimal = Decimal(value)
    except (InvalidOperation, TypeError) as error:
        raise ValueError(f"invalid decimal value: {value!r}") from error
    if not decimal.is_finite():
        raise ValueError("decimal value must be finite")
    if decimal < 0 or (not allow_zero and decimal == 0):
        message = (
            "decimal value must be nonnegative"
            if allow_zero
            else "decimal value must be positive"
        )
        raise ValueError(message)
    sign, digits, exponent = decimal.as_tuple()
    fractional_digits = max(0, -exponent)
    integer_digits = max(0, len(digits) + exponent)
    if fractional_digits > _DECIMAL_SCALE:
        raise ValueError("decimal value exceeds ClickHouse scale 38")
    if integer_digits > _DECIMAL_INTEGER_DIGITS:
        raise ValueError("decimal value exceeds ClickHouse Decimal(76, 38) range")
    return format(decimal, "f")
