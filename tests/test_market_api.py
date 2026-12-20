import httpx
from fastapi.testclient import TestClient

from crypto_platform.api import websocket as websocket_api
from crypto_platform.api.clickhouse import (
    ClickHouseQueryFailed,
    ClickHouseReadRepository,
    ClickHouseUnavailable,
)
from crypto_platform.api.main import create_app
from crypto_platform.api.websocket import SubscriptionHub, _handle_client_message

BOOK = {
    "symbol": "BTCUSDT",
    "book_version": 7,
    "update_id": 107,
    "generated_at": "2026-12-20T05:00:00.000Z",
    "received_at": "2026-12-20T05:00:01.000Z",
    "best_bid_price": "100.00",
    "best_bid_quantity": "2.00",
    "best_ask_price": "101.00",
    "best_ask_quantity": "1.00",
    "spread": "1.00",
    "mid_price": "100.50",
    "bid_depth": "5.00",
    "ask_depth": "4.00",
    "depth_imbalance": "0.1111111111111111111111111111111111",
    "microprice": "100.6666666666666666666666666666667",
}

METRIC = {
    "symbol": "BTCUSDT",
    "window_type": "event_time",
    "window_start": "2026-12-20T05:00:00.000Z",
    "window_end": "2026-12-20T05:00:10.000Z",
    "window_revision": 2,
    "trade_count": 3,
    "base_quantity": "0.03",
    "quote_volume": "3.00",
    "buy_aggressor_quantity": "0.03",
    "sell_aggressor_quantity": "0",
    "delta_quantity": "0.03",
    "cvd": "0.15",
    "received_at": "2026-12-20T05:00:11.000Z",
}


class FakeRepository:
    def __init__(self):
        self.history_args = None
        self.requested_symbols = []
        self.fail_overview = False
        self.fail_query = False

    def overview(self):
        if self.fail_overview:
            raise ClickHouseUnavailable("ClickHouse is not reachable")
        return {
            "status": "ok",
            "clickhouse": "connected",
            "latest_trade_window": "2026-12-20T05:00:10.000Z",
            "latest_book_snapshot": "2026-12-20T05:00:00.000Z",
            "quality_issue_count": 4,
        }

    def latest_book(self, symbol):
        self.requested_symbols.append(symbol)
        return BOOK if symbol == "BTCUSDT" else None

    def trade_history(self, **kwargs):
        self.history_args = kwargs
        return [METRIC, METRIC, METRIC]

    def quality_status(self):
        if self.fail_query:
            raise ClickHouseQueryFailed("ClickHouse query failed")
        return {
            "total": 4,
            "by_code": [
                {
                    "issue_code": "INVALID_JSON",
                    "count": 3,
                    "latest_at": "2026-12-20T05:01:00.000Z",
                },
                {
                    "issue_code": "LATE_CORRECTION",
                    "count": 1,
                    "latest_at": "2026-12-20T05:00:11.000Z",
                },
            ],
        }


class NoopBridge:
    async def start(self):
        pass

    async def stop(self):
        pass


def api_app(repository=None):
    return create_app(repository or FakeRepository(), kafka_bridge=NoopBridge())


def test_overview_reports_freshness_and_quality_counts():
    client = TestClient(api_app())

    response = client.get("/api/v1/overview")

    assert response.status_code == 200
    assert response.json()["quality_issue_count"] == 4
    assert response.json()["clickhouse"] == "connected"


def test_latest_book_normalizes_symbol_and_returns_exact_decimal_text():
    repository = FakeRepository()
    client = TestClient(api_app(repository))

    response = client.get("/api/v1/orderbook/btcusdt/latest")

    assert response.status_code == 200
    assert repository.requested_symbols == ["BTCUSDT"]
    assert response.json()["microprice"] == BOOK["microprice"]
    assert response.json()["generated_at"].endswith("Z")


def test_missing_latest_book_uses_documented_404_error_code():
    client = TestClient(api_app())

    response = client.get("/api/v1/orderbook/ETHUSDT/latest")

    assert response.status_code == 404
    assert response.json()["code"] == "BOOK_NOT_FOUND"


def test_invalid_book_symbol_uses_documented_400_error_code():
    client = TestClient(api_app())

    response = client.get("/api/v1/orderbook/BTC-USDT/latest")

    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_SYMBOL"


def test_trade_history_filters_and_paginates():
    repository = FakeRepository()
    client = TestClient(api_app(repository))

    response = client.get(
        "/api/v1/metrics/trades",
        params={
            "start_time": "2026-12-20T00:00:00Z",
            "end_time": "2026-12-21T00:00:00Z",
            "symbol": "btcusdt",
            "window_type": "event_time",
            "limit": 2,
            "offset": 5,
        },
    )

    assert response.status_code == 200
    assert len(response.json()["data"]) == 2
    assert response.json()["has_more"] is True
    assert response.json()["next_offset"] == 7
    assert repository.history_args["symbol"] == "BTCUSDT"
    assert repository.history_args["window_type"] == "event_time"
    assert repository.history_args["offset"] == 5
    assert repository.history_args["start_time"].endswith("+00:00")


def test_trade_history_rejects_invalid_range_with_stable_error_code():
    client = TestClient(api_app())

    response = client.get(
        "/api/v1/metrics/trades",
        params={
            "start_time": "2026-12-21T00:00:00Z",
            "end_time": "2026-12-20T00:00:00Z",
        },
    )

    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_TIME_RANGE"


def test_trade_history_requires_timezone_offsets():
    client = TestClient(api_app())

    response = client.get(
        "/api/v1/metrics/trades",
        params={
            "start_time": "2026-12-20T00:00:00",
            "end_time": "2026-12-21T00:00:00Z",
        },
    )

    assert response.status_code == 400
    assert response.json()["code"] == "TIMEZONE_REQUIRED"


def test_validation_and_clickhouse_failures_have_stable_error_shapes():
    repository = FakeRepository()
    client = TestClient(api_app(repository))
    invalid_limit = client.get(
        "/api/v1/metrics/trades",
        params={
            "start_time": "2026-12-20T00:00:00Z",
            "end_time": "2026-12-21T00:00:00Z",
            "limit": 0,
        },
    )
    assert invalid_limit.status_code == 422
    assert invalid_limit.json()["code"] == "VALIDATION_ERROR"

    repository.fail_overview = True
    unavailable = client.get("/api/v1/overview")
    assert unavailable.status_code == 503
    assert unavailable.json()["code"] == "CLICKHOUSE_UNAVAILABLE"


def test_quality_endpoint_and_openapi_are_published():
    client = TestClient(api_app())

    quality = client.get("/api/v1/quality")
    openapi = client.get("/openapi.json").json()

    assert quality.status_code == 200
    assert quality.json()["total"] == 4
    assert openapi["info"]["title"] == "Crypto Market Intelligence API"
    assert "/api/v1/metrics/trades" in openapi["paths"]


def test_clickhouse_filters_are_bound_as_query_parameters():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, text="")

    repository = ClickHouseReadRepository(transport=httpx.MockTransport(handler))
    try:
        repository.trade_history(
            start_time="2026-12-20T00:00:00+00:00",
            end_time="2026-12-21T00:00:00+00:00",
            symbol="BTC' OR 1=1",
            window_type="event_time",
            limit=10,
            offset=0,
        )
    finally:
        repository.close()

    query = requests[0].url.params["query"]
    assert "BTC' OR 1=1" not in query
    assert requests[0].url.params["param_symbol"] == "BTC' OR 1=1"
    assert requests[0].url.params["param_limit"] == "11"


def test_clickhouse_query_failure_uses_documented_502_code():
    repository = FakeRepository()
    repository.fail_query = True
    client = TestClient(api_app(repository))

    response = client.get("/api/v1/quality")

    assert response.status_code == 502
    assert response.json()["code"] == "CLICKHOUSE_QUERY_FAILED"


def test_market_websocket_supports_subscribe_and_unsubscribe():
    client = TestClient(api_app())

    with client.websocket_connect("/ws/market") as websocket:
        assert websocket.receive_json()["type"] == "connected"
        websocket.send_json({"action": "subscribe", "channel": "trades", "symbol": "btcusdt"})
        assert websocket.receive_json() == {
            "type": "subscription",
            "action": "subscribe",
            "channel": "trades",
            "symbol": "BTCUSDT",
        }
        websocket.send_json({"action": "unsubscribe", "channel": "trades", "symbol": "BTCUSDT"})
        assert websocket.receive_json()["action"] == "unsubscribe"
        websocket.send_json({"action": "subscribe", "channel": "unknown", "symbol": "BTCUSDT"})
        error = websocket.receive_json()
        assert error["type"] == "error"
        assert error["code"] == "INVALID_SUBSCRIPTION"


def test_websocket_hub_isolates_a_slow_client():
    hub = SubscriptionHub(queue_size=1)
    slow = hub.connect(None)
    healthy = hub.connect(None)
    hub.subscribe(slow, "trades", "BTCUSDT")
    hub.subscribe(healthy, "trades", "BTCUSDT")

    hub.publish("trades", {"symbol": "BTCUSDT", "trade_count": 1})
    healthy.queue.get_nowait()
    hub.publish("trades", {"symbol": "BTCUSDT", "trade_count": 2})

    assert slow.slow is True
    assert healthy.slow is False
    assert healthy.queue.qsize() == 1


def test_websocket_heartbeat_requires_matching_pong():
    hub = SubscriptionHub()
    client = hub.connect(None)

    unexpected = _handle_client_message({"action": "pong", "id": "wrong"}, client, hub, "right")
    acknowledged = _handle_client_message(
        {"action": "pong", "id": "right"}, client, hub, "right"
    )

    assert unexpected["code"] == "UNEXPECTED_PONG"
    assert acknowledged == {"type": "heartbeat_ack", "id": "right"}


def test_market_websocket_sends_heartbeat_and_accepts_pong(monkeypatch):
    monkeypatch.setattr(websocket_api, "HEARTBEAT_INTERVAL", 0.01)
    client = TestClient(api_app())

    with client.websocket_connect("/ws/market") as websocket:
        assert websocket.receive_json()["type"] == "connected"
        heartbeat = websocket.receive_json()
        assert heartbeat["type"] == "heartbeat"
        websocket.send_json({"action": "pong", "id": heartbeat["id"]})
        acknowledgement = websocket.receive_json()
        assert acknowledgement == {"type": "heartbeat_ack", "id": heartbeat["id"]}
