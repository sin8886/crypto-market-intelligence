"""FastAPI application exposing read-only market analytics."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from fastapi import FastAPI, Query, Request, WebSocket
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from crypto_platform.api.clickhouse import (
    ClickHouseQueryFailed,
    ClickHouseReadRepository,
    ClickHouseUnavailable,
)
from crypto_platform.api.replay import (
    RawArchiveReader,
    ReplayArchiveError,
    ReplayRangeTooLarge,
    serve_replay_websocket,
)
from crypto_platform.api.websocket import (
    KafkaWebSocketBridge,
    SubscriptionHub,
    serve_websocket,
)


class ApiError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        self.status_code = status_code
        self.code = code
        self.message = message


def _as_utc_datetime(value: Any) -> Any:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    return value


class ErrorResponse(BaseModel):
    code: str
    message: str
    details: list[dict[str, Any]] | None = None


class OverviewResponse(BaseModel):
    status: Literal["ok"]
    clickhouse: Literal["connected"]
    latest_trade_window: datetime | None
    latest_book_snapshot: datetime | None
    quality_issue_count: int = Field(ge=0)

    _utc_fields = field_validator("latest_trade_window", "latest_book_snapshot", mode="before")(
        _as_utc_datetime
    )


class BookResponse(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    symbol: str
    book_version: int = Field(ge=0)
    update_id: int = Field(ge=0)
    generated_at: datetime
    received_at: datetime
    best_bid_price: Decimal = Field(gt=0)
    best_bid_quantity: Decimal = Field(gt=0)
    best_ask_price: Decimal = Field(gt=0)
    best_ask_quantity: Decimal = Field(gt=0)
    spread: Decimal = Field(gt=0)
    mid_price: Decimal = Field(gt=0)
    bid_depth: Decimal = Field(ge=0)
    ask_depth: Decimal = Field(ge=0)
    depth_imbalance: Decimal = Field(ge=-1, le=1)
    microprice: Decimal = Field(gt=0)

    _utc_fields = field_validator("generated_at", "received_at", mode="before")(_as_utc_datetime)


class TradeMetric(BaseModel):
    symbol: str
    window_type: Literal["event_time", "processing_time"]
    window_start: datetime
    window_end: datetime
    window_revision: int = Field(ge=1)
    trade_count: int = Field(ge=0)
    base_quantity: Decimal = Field(ge=0)
    quote_volume: Decimal = Field(ge=0)
    buy_aggressor_quantity: Decimal = Field(ge=0)
    sell_aggressor_quantity: Decimal = Field(ge=0)
    delta_quantity: Decimal
    cvd: Decimal
    received_at: datetime

    _utc_fields = field_validator("window_start", "window_end", "received_at", mode="before")(
        _as_utc_datetime
    )


class TradeHistoryResponse(BaseModel):
    data: list[TradeMetric]
    limit: int
    offset: int
    has_more: bool
    next_offset: int | None


class QualityItem(BaseModel):
    issue_code: str
    count: int = Field(ge=0)
    latest_at: datetime

    _utc_fields = field_validator("latest_at", mode="before")(_as_utc_datetime)


class QualityResponse(BaseModel):
    total: int = Field(ge=0)
    by_code: list[QualityItem]


class RawReplayEvent(BaseModel):
    record: dict[str, Any]
    gaps_before: list[dict[str, Any]]


class RawReplayResponse(BaseModel):
    start_time: datetime
    end_time: datetime
    total: int
    total_gaps: int
    offset: int
    limit: int
    has_more: bool
    next_offset: int | None
    events: list[RawReplayEvent]


def create_app(
    repository: ClickHouseReadRepository | Any | None = None,
    *,
    websocket_hub: SubscriptionHub | None = None,
    kafka_bridge: Any | None = None,
    replay_reader: RawArchiveReader | None = None,
) -> FastAPI:
    hub = websocket_hub or SubscriptionHub()
    bridge = kafka_bridge or KafkaWebSocketBridge(hub)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await bridge.start()
        try:
            yield
        finally:
            await bridge.stop()

    app = FastAPI(
        title="Crypto Market Intelligence API",
        version="1.0.0",
        description=(
            "Read-only API for market overview, trusted order-book snapshots, "
            "historical trade-window metrics, and data-quality status."
        ),
        openapi_tags=[
            {"name": "overview", "description": "Service and data freshness overview."},
            {"name": "orderbook", "description": "Latest trusted book metrics."},
            {"name": "metrics", "description": "Historical trade-window metrics."},
            {"name": "quality", "description": "Quality audit summaries."},
        ],
        lifespan=lifespan,
    )
    cors_origins = [
        origin.strip()
        for origin in os.getenv(
            "API_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"
        ).split(",")
        if origin.strip()
    ]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=False,
        allow_methods=["GET", "OPTIONS"],
        allow_headers=["Accept", "Content-Type"],
    )
    app.state.repository = (
        repository
        if repository is not None
        else ClickHouseReadRepository(
            os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123"),
            username=os.getenv("CLICKHOUSE_USER", "crypto"),
            password=os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
        )
    )
    app.state.websocket_hub = hub
    app.state.replay_reader = replay_reader or RawArchiveReader(
        os.getenv("RAW_ARCHIVE_ROOT", "data/raw/archive")
    )

    @app.exception_handler(ApiError)
    async def api_error_handler(_: Request, error: ApiError) -> JSONResponse:
        body = ErrorResponse(code=error.code, message=error.message)
        return JSONResponse(status_code=error.status_code, content=body.model_dump())

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(_: Request, error: RequestValidationError) -> JSONResponse:
        body = ErrorResponse(
            code="VALIDATION_ERROR",
            message="One or more request parameters are invalid",
            details=[
                {"field": ".".join(str(part) for part in item["loc"]), "message": item["msg"]}
                for item in error.errors()
            ],
        )
        return JSONResponse(status_code=422, content=body.model_dump())

    @app.exception_handler(ClickHouseUnavailable)
    async def unavailable_error_handler(_: Request, error: ClickHouseUnavailable) -> JSONResponse:
        body = ErrorResponse(code="CLICKHOUSE_UNAVAILABLE", message=str(error))
        return JSONResponse(status_code=503, content=body.model_dump())

    @app.exception_handler(ClickHouseQueryFailed)
    async def query_error_handler(_: Request, error: ClickHouseQueryFailed) -> JSONResponse:
        body = ErrorResponse(code="CLICKHOUSE_QUERY_FAILED", message=str(error))
        return JSONResponse(status_code=502, content=body.model_dump())

    @app.get("/healthz", tags=["overview"], summary="Check API process health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.websocket("/ws/market")
    async def market_websocket(websocket: WebSocket) -> None:
        await serve_websocket(websocket, app.state.websocket_hub)

    @app.websocket("/ws/replay")
    async def replay_websocket(websocket: WebSocket) -> None:
        await serve_replay_websocket(websocket, app.state.replay_reader)

    @app.get(
        "/api/v1/overview",
        response_model=OverviewResponse,
        responses={502: {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
        tags=["overview"],
        summary="Get service health and latest data timestamps",
    )
    def overview() -> OverviewResponse:
        return OverviewResponse.model_validate(app.state.repository.overview())

    @app.get(
        "/api/v1/orderbook/{symbol}/latest",
        response_model=BookResponse,
        responses={
            400: {"model": ErrorResponse},
            404: {"model": ErrorResponse},
            502: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
        tags=["orderbook"],
        summary="Get the latest trusted order-book snapshot metrics",
    )
    def latest_book(symbol: str) -> BookResponse:
        normalized = symbol.upper()
        if (
            len(normalized) < 5
            or len(normalized) > 20
            or not normalized.isascii()
            or not normalized.isalnum()
        ):
            raise ApiError(400, "INVALID_SYMBOL", "symbol must contain 5 to 20 letters or digits")
        result = app.state.repository.latest_book(normalized)
        if result is None:
            raise ApiError(404, "BOOK_NOT_FOUND", f"No trusted book snapshot for {normalized}")
        return BookResponse.model_validate(result)

    @app.get(
        "/api/v1/metrics/trades",
        response_model=TradeHistoryResponse,
        responses={
            400: {"model": ErrorResponse},
            422: {"model": ErrorResponse},
            502: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
        tags=["metrics"],
        summary="Query historical trade-window metrics",
    )
    def trade_history(
        start_time: datetime,
        end_time: datetime,
        symbol: str | None = Query(
            default=None, min_length=5, max_length=20, pattern="^[A-Za-z0-9]+$"
        ),
        window_type: Literal["event_time", "processing_time"] | None = None,
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0, le=18_446_744_073_709_551_615),
    ) -> TradeHistoryResponse:
        if start_time.tzinfo is None or start_time.utcoffset() is None:
            raise ApiError(400, "TIMEZONE_REQUIRED", "start_time must include a timezone")
        if end_time.tzinfo is None or end_time.utcoffset() is None:
            raise ApiError(400, "TIMEZONE_REQUIRED", "end_time must include a timezone")
        start_utc = start_time.astimezone(UTC)
        end_utc = end_time.astimezone(UTC)
        if start_utc >= end_utc:
            raise ApiError(400, "INVALID_TIME_RANGE", "start_time must be earlier than end_time")
        rows = app.state.repository.trade_history(
            start_time=start_utc.isoformat(timespec="milliseconds"),
            end_time=end_utc.isoformat(timespec="milliseconds"),
            symbol=symbol.upper() if symbol else None,
            window_type=window_type,
            limit=limit,
            offset=offset,
        )
        has_more = len(rows) > limit
        data = rows[:limit]
        return TradeHistoryResponse(
            data=data,
            limit=limit,
            offset=offset,
            has_more=has_more,
            next_offset=offset + limit if has_more else None,
        )

    @app.get(
        "/api/v1/quality",
        response_model=QualityResponse,
        responses={502: {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
        tags=["quality"],
        summary="Get audited data-quality issue counts",
    )
    def quality_status() -> QualityResponse:
        return QualityResponse.model_validate(app.state.repository.quality_status())

    @app.get(
        "/api/v1/replay/raw",
        response_model=RawReplayResponse,
        responses={
            400: {"model": ErrorResponse},
            413: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
        tags=["metrics"],
        summary="Query committed RAW archive records and offset gaps",
    )
    def raw_replay_history(
        start_time: datetime,
        end_time: datetime,
        symbol: str | None = Query(
            default=None, min_length=5, max_length=20, pattern="^[A-Za-z0-9]+$"
        ),
        event_type: str | None = Query(default=None, min_length=1, max_length=40),
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0, le=18_446_744_073_709_551_615),
    ) -> RawReplayResponse:
        if start_time.tzinfo is None or start_time.utcoffset() is None:
            raise ApiError(400, "TIMEZONE_REQUIRED", "start_time must include a timezone")
        if end_time.tzinfo is None or end_time.utcoffset() is None:
            raise ApiError(400, "TIMEZONE_REQUIRED", "end_time must include a timezone")
        try:
            result = app.state.replay_reader.query(
                start_time=start_time,
                end_time=end_time,
                symbol=symbol.upper() if symbol else None,
                event_type=event_type,
                limit=limit,
                offset=offset,
            )
        except ValueError as error:
            raise ApiError(400, "INVALID_REPLAY_RANGE", str(error)) from error
        except ReplayRangeTooLarge as error:
            raise ApiError(413, "REPLAY_RANGE_TOO_LARGE", str(error)) from error
        except ReplayArchiveError as error:
            raise ApiError(503, "RAW_ARCHIVE_UNAVAILABLE", str(error)) from error
        return RawReplayResponse.model_validate(result)

    return app


app = create_app()
