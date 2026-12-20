"""ClickHouse batch and streaming sinks for DWS and ADS analytics."""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

import httpx

from crypto_platform.storage.clickhouse_dwd import KafkaSourcePosition


class ClickHouseAnalyticsWriter:
    """Write Flink aggregate and book-metric records to DWS and ADS."""

    def __init__(
        self,
        endpoint: str = "http://localhost:8123",
        *,
        username: str = "crypto",
        password: str = "crypto-local",
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
        max_attempts: int = 3,
        retry_base_delay: float = 0.25,
        retry_sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        if retry_base_delay < 0:
            raise ValueError("retry_base_delay must be nonnegative")
        self._client = httpx.Client(
            base_url=endpoint.rstrip("/"),
            auth=(username, password),
            timeout=timeout,
            transport=transport,
        )
        self._max_attempts = max_attempts
        self._retry_base_delay = retry_base_delay
        self._retry_sleep = retry_sleep

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ClickHouseAnalyticsWriter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def insert_trade_aggregates(
        self, records: Iterable[tuple[dict[str, Any], KafkaSourcePosition]]
    ) -> int:
        rows = [_trade_row(event, source) for event, source in records]
        self._insert_both("trade_window_metrics", "trade_window_overview", rows)
        return len(rows)

    def write_trade_aggregate(
        self, event: dict[str, Any], source: KafkaSourcePosition
    ) -> int:
        return self.insert_trade_aggregates([(event, source)])

    def insert_book_metrics(
        self, records: Iterable[tuple[dict[str, Any], KafkaSourcePosition]]
    ) -> int:
        rows = [_book_row(event, source) for event, source in records]
        self._insert_both("book_metrics", "latest_book_metrics", rows)
        return len(rows)

    def write_book_metrics(
        self, event: dict[str, Any], source: KafkaSourcePosition
    ) -> int:
        return self.insert_book_metrics([(event, source)])

    def record_quality_issue(
        self,
        source: KafkaSourcePosition,
        *,
        issue_code: str,
        detail: str,
        raw_payload: str,
        symbol: str = "",
    ) -> None:
        """Persist a malformed or rejected source record for later audit."""
        row = {
            **_source(source),
            "symbol": symbol,
            "issue_code": issue_code,
            "detail": detail[:2000],
            "raw_payload": raw_payload,
            "audited_at": _now_text(),
        }
        self._insert("market_ops", "quality_audit", [row])

    def record_backfill_run(
        self,
        *,
        run_id: str,
        source_path: str,
        status: str,
        started_at: str,
        records_read: int,
        records_written: int,
        records_rejected: int,
        error: str = "",
    ) -> None:
        if status not in {"RUNNING", "COMPLETED", "FAILED"}:
            raise ValueError("invalid backfill status")
        updated_at = _now_text()
        row = {
            "run_id": run_id,
            "source_path": source_path,
            "status": status,
            "started_at": started_at,
            "finished_at": updated_at if status != "RUNNING" else None,
            "updated_at": updated_at,
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": records_rejected,
            "error": error[:2000],
        }
        self._insert("market_ops", "backfill_runs", [row])

    def reconcile_trade_windows(self) -> dict[str, Any]:
        """Compare deduplicated DWS and ADS counts and aggregate totals."""
        query = """
SELECT 'dws' AS layer, count() AS rows, sum(trade_count) AS trades,
       sum(base_quantity) AS base_quantity, sum(quote_volume) AS quote_volume
FROM (SELECT * FROM market_dws.trade_window_metrics FINAL)
UNION ALL
SELECT 'ads' AS layer, count() AS rows, sum(trade_count) AS trades,
       sum(base_quantity) AS base_quantity, sum(quote_volume) AS quote_volume
FROM (SELECT * FROM market_ads.trade_window_overview FINAL)
FORMAT JSONEachRow
"""
        response = self._client.post("/", params={"query": query})
        response.raise_for_status()
        rows = [
            json.loads(line, parse_float=Decimal)
            for line in response.text.splitlines()
            if line
        ]
        result = {row["layer"]: row for row in rows}
        if set(result) != {"dws", "ads"}:
            raise ValueError("reconciliation query did not return both layers")
        fields = ("rows", "trades", "base_quantity", "quote_volume")
        result["matches"] = all(result["dws"][key] == result["ads"][key] for key in fields)
        return result

    def _insert_both(
        self, dws_table: str, ads_table: str, rows: list[dict[str, Any]]
    ) -> None:
        if not rows:
            return
        self._insert("market_dws", dws_table, rows)
        self._insert("market_ads", ads_table, rows)

    def _insert(self, database: str, table: str, rows: list[dict[str, Any]]) -> None:
        body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)
        self._post_with_retry(
            params={
                "query": f"INSERT INTO {database}.{table} FORMAT JSONEachRow",
                "input_format_json_read_numbers_as_strings": "1",
                "date_time_input_format": "best_effort",
            },
            content=body.encode("utf-8"),
            headers={"Content-Type": "application/x-ndjson"},
        )

    def _post_with_retry(self, **kwargs: Any) -> httpx.Response:
        for attempt in range(self._max_attempts):
            try:
                response = self._client.post("/", **kwargs)
            except (httpx.TimeoutException, httpx.NetworkError):
                if attempt + 1 == self._max_attempts:
                    raise
            else:
                retryable = response.status_code in {408, 425, 429} or response.status_code >= 500
                if not retryable or attempt + 1 == self._max_attempts:
                    response.raise_for_status()
                    return response
            self._retry_sleep(self._retry_base_delay * (2**attempt))
        raise RuntimeError("ClickHouse retry loop exited unexpectedly")


def _trade_row(event: dict[str, Any], source: KafkaSourcePosition) -> dict[str, Any]:
    if event.get("window_type") not in {"event_time", "processing_time"}:
        raise ValueError("unsupported trade aggregate window_type")
    buy_quantity = _decimal(event, "buy_aggressor_quantity")
    sell_quantity = _decimal(event, "sell_aggressor_quantity")
    delta = event.get("delta_quantity")
    if delta is None:
        with localcontext() as context:
            context.prec = 76
            delta = Decimal(buy_quantity) - Decimal(sell_quantity)
    cvd = event.get("cvd")
    if cvd is None:
        # Older Flink output did not carry cumulative state. Persist the
        # window delta as the only truthful value available for that record.
        cvd = delta
    return {
        "symbol": _required_text(event, "symbol"),
        "window_type": event["window_type"],
        "window_start": _timestamp(event, "window_start"),
        "window_end": _timestamp(event, "window_end"),
        "window_revision": _nonnegative_int(event, "window_revision", default=1),
        "trade_count": _nonnegative_int(event, "trade_count"),
        "base_quantity": _decimal(event, "base_quantity"),
        "quote_volume": _decimal(event, "quote_volume"),
        "buy_aggressor_quantity": buy_quantity,
        "sell_aggressor_quantity": sell_quantity,
        "delta_quantity": _decimal_value(delta, "delta_quantity", signed=True),
        "cvd": _decimal_value(cvd, "cvd", signed=True),
        "received_at": _timestamp(event, "received_at", default=True),
        **_source(source),
    }


def _book_row(event: dict[str, Any], source: KafkaSourcePosition) -> dict[str, Any]:
    if event.get("metric_type") != "trusted_book_snapshot":
        raise ValueError("only trusted_book_snapshot metrics can be persisted")
    row: dict[str, Any] = {
        "symbol": _required_text(event, "symbol"),
        "book_version": _nonnegative_int(event, "book_version"),
        "update_id": _nonnegative_int(event, "update_id"),
        "generated_at": _timestamp(event, "generated_at"),
        "received_at": _timestamp(event, "received_at", default=True),
    }
    for field in (
        "best_bid_price", "best_bid_quantity", "best_ask_price", "best_ask_quantity",
        "spread", "mid_price", "bid_depth", "ask_depth", "microprice",
    ):
        row[field] = _decimal(event, field)
    row["depth_imbalance"] = _decimal(event, "depth_imbalance", signed=True)
    return {**row, **_source(source)}


def _source(source: KafkaSourcePosition) -> dict[str, Any]:
    return {
        "source_topic": source.topic,
        "source_partition": source.partition,
        "source_offset": source.offset,
    }


def _required_text(event: dict[str, Any], field: str) -> str:
    value = event.get(field)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a nonempty string")
    return value


def _timestamp(event: dict[str, Any], field: str, *, default: bool = False) -> str:
    value = event.get(field)
    if value is None and default:
        from datetime import UTC, datetime

        return datetime.now(UTC).isoformat(timespec="milliseconds")
    if not isinstance(value, str):
        raise ValueError(f"{field} must be an ISO timestamp string")
    from datetime import UTC, datetime

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"invalid {field} timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} timestamp must include a timezone")
    return parsed.astimezone(UTC).isoformat(timespec="milliseconds")


def _nonnegative_int(
    event: dict[str, Any], field: str, *, default: int | None = None
) -> int:
    value = event.get(field, default)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a nonnegative integer")
    return value


def _now_text() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _decimal(event: dict[str, Any], field: str, *, signed: bool = False) -> str:
    return _decimal_value(event.get(field), field, signed=signed)


def _decimal_value(value: Any, field: str, *, signed: bool = False) -> str:
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise ValueError(f"{field} must be an exact decimal string, integer, or Decimal")
    try:
        number = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError(f"invalid decimal value for {field}") from error
    if not number.is_finite() or (not signed and number < 0):
        raise ValueError(f"{field} must be finite and nonnegative")
    _, digits, exponent = number.as_tuple()
    if max(0, -exponent) > 38 or max(0, len(digits) + exponent) > 38:
        raise ValueError(f"{field} exceeds Decimal(76, 38) range")
    return format(number, "f")
