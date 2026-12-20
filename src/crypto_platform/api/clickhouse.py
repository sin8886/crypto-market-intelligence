"""Small read-only ClickHouse HTTP repository used by the market API."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import httpx


class ClickHouseUnavailable(Exception):
    """ClickHouse could not be reached."""


class ClickHouseQueryFailed(Exception):
    """ClickHouse rejected a query or returned an invalid response."""


class ClickHouseReadRepository:
    def __init__(
        self,
        endpoint: str = "http://localhost:8123",
        *,
        username: str = "crypto",
        password: str = "crypto-local",
        timeout: float = 5.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._client = httpx.Client(
            base_url=endpoint.rstrip("/"),
            auth=(username, password),
            timeout=timeout,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def overview(self) -> dict[str, Any]:
        trade = self._query(
            "SELECT window_end AS latest_at "
            "FROM (SELECT * FROM market_dws.trade_window_metrics FINAL) "
            "ORDER BY window_end DESC LIMIT 1 FORMAT JSONEachRow"
        )
        book = self._query(
            "SELECT generated_at AS latest_at "
            "FROM (SELECT * FROM market_dws.book_metrics FINAL) "
            "ORDER BY generated_at DESC LIMIT 1 FORMAT JSONEachRow"
        )
        quality = self._query(
            "SELECT count() AS total FROM "
            "(SELECT * FROM market_ops.quality_audit FINAL) FORMAT JSONEachRow"
        )
        return {
            "status": "ok",
            "clickhouse": "connected",
            "latest_trade_window": trade[0]["latest_at"] if trade else None,
            "latest_book_snapshot": book[0]["latest_at"] if book else None,
            "quality_issue_count": int(quality[0]["total"]) if quality else 0,
        }

    def latest_book(self, symbol: str) -> dict[str, Any] | None:
        rows = self._query(
            "SELECT symbol, book_version, update_id, generated_at, received_at, "
            "best_bid_price, best_bid_quantity, best_ask_price, best_ask_quantity, "
            "spread, mid_price, bid_depth, ask_depth, depth_imbalance, microprice "
            "FROM (SELECT * FROM market_dws.book_metrics FINAL) "
            "WHERE symbol = {symbol:String} "
            "ORDER BY generated_at DESC, book_version DESC LIMIT 1 FORMAT JSONEachRow",
            {"symbol": symbol},
        )
        return rows[0] if rows else None

    def trade_history(
        self,
        *,
        start_time: str,
        end_time: str,
        symbol: str | None,
        window_type: str | None,
        limit: int,
        offset: int,
    ) -> list[dict[str, Any]]:
        filters = [
            "window_start >= parseDateTime64BestEffort({start_time:String}, 3, 'UTC')",
            "window_start < parseDateTime64BestEffort({end_time:String}, 3, 'UTC')",
        ]
        params: dict[str, Any] = {
            "start_time": start_time,
            "end_time": end_time,
            "limit": limit + 1,
            "offset": offset,
        }
        if symbol is not None:
            filters.append("symbol = {symbol:String}")
            params["symbol"] = symbol
        if window_type is not None:
            filters.append("window_type = {window_type:String}")
            params["window_type"] = window_type
        where = " AND ".join(filters)
        return self._query(
            "SELECT symbol, window_type, window_start, window_end, window_revision, "
            "trade_count, base_quantity, quote_volume, buy_aggressor_quantity, "
            "sell_aggressor_quantity, delta_quantity, cvd, received_at "
            "FROM (SELECT * FROM market_dws.trade_window_metrics FINAL) "
            f"WHERE {where} ORDER BY window_start ASC, symbol ASC, window_type ASC "
            "LIMIT {limit:UInt32} OFFSET {offset:UInt64} FORMAT JSONEachRow",
            params,
        )

    def quality_status(self) -> dict[str, Any]:
        rows = self._query(
            "SELECT issue_code, count() AS count, max(audited_at) AS latest_at "
            "FROM (SELECT * FROM market_ops.quality_audit FINAL) "
            "GROUP BY issue_code ORDER BY issue_code FORMAT JSONEachRow"
        )
        items = [
            {
                "issue_code": row["issue_code"],
                "count": int(row["count"]),
                "latest_at": row["latest_at"],
            }
            for row in rows
        ]
        return {"total": sum(item["count"] for item in items), "by_code": items}

    def _query(
        self, query: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        request_params = {"query": query}
        request_params.update({f"param_{key}": value for key, value in (params or {}).items()})
        try:
            response = self._client.post("/", params=request_params)
        except (httpx.TimeoutException, httpx.NetworkError) as error:
            raise ClickHouseUnavailable("ClickHouse is not reachable") from error
        if response.status_code >= 500:
            raise ClickHouseUnavailable("ClickHouse is temporarily unavailable")
        if response.is_error:
            raise ClickHouseQueryFailed("ClickHouse query failed")
        try:
            return [
                json.loads(line, parse_float=Decimal)
                for line in response.text.splitlines()
                if line.strip()
            ]
        except (json.JSONDecodeError, TypeError) as error:
            raise ClickHouseQueryFailed("ClickHouse returned invalid JSON") from error
