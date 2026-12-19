import asyncio

import httpx
import pytest

from crypto_platform.clients.rest_client import (
    BinanceRestClient,
    DepthSnapshot,
)


def run_async(coro):
    return asyncio.run(coro)


def make_client(handler):
    transport = httpx.MockTransport(handler)
    client = httpx.AsyncClient(transport=transport)

    return BinanceRestClient(
        base_url="https://test.binance.local",
        client=client,
    )


def test_get_btcusdt_depth_snapshot():
    def handler(request):
        assert request.url.path == "/api/v3/depth"
        assert request.url.params["symbol"] == "BTCUSDT"
        assert request.url.params["limit"] == "100"

        return httpx.Response(
            200,
            json={
                "lastUpdateId": 123456,
                "bids": [["65000.10", "1.25"]],
                "asks": [["65001.20", "0.75"]],
            },
            headers={"X-MBX-USED-WEIGHT-1M": "5"},
        )

    async def scenario():
        client = make_client(handler)
        try:
            snapshot = await client.get_depth_snapshot("BTCUSDT")
        finally:
            await client._client.aclose()

        assert isinstance(snapshot, DepthSnapshot)
        assert snapshot.symbol == "BTCUSDT"
        assert snapshot.last_update_id == 123456
        assert snapshot.bids == (("65000.10", "1.25"),)
        assert snapshot.asks == (("65001.20", "0.75"),)
        assert snapshot.used_weight == "5"

    run_async(scenario())


def test_get_ethusdt_depth_snapshot_with_custom_limit():
    def handler(request):
        assert request.url.params["symbol"] == "ETHUSDT"
        assert request.url.params["limit"] == "500"

        return httpx.Response(
            200,
            json={
                "lastUpdateId": 789,
                "bids": [["3000.50", "2.0"]],
                "asks": [["3001.00", "1.5"]],
            },
        )

    async def scenario():
        client = make_client(handler)
        try:
            snapshot = await client.get_depth_snapshot("ethusdt", limit=500)
        finally:
            await client._client.aclose()

        assert snapshot.symbol == "ETHUSDT"
        assert snapshot.last_update_id == 789
        assert snapshot.bids == (("3000.50", "2.0"),)

    run_async(scenario())


@pytest.mark.parametrize("symbol", ["BNBUSDT", "BTCUSDC", ""])
def test_rejects_unsupported_symbol(symbol):
    async def scenario():
        client = BinanceRestClient()
        with pytest.raises(ValueError, match="Unsupported symbol"):
            await client.get_depth_snapshot(symbol)

    run_async(scenario())


@pytest.mark.parametrize("limit", [0, -1, 7501, 10000])
def test_rejects_invalid_limit(limit):
    async def scenario():
        client = BinanceRestClient()
        with pytest.raises(ValueError, match="limit must be"):
            await client.get_depth_snapshot("BTCUSDT", limit=limit)

    run_async(scenario())


def test_rejects_boolean_last_update_id():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "lastUpdateId": True,
                "bids": [],
                "asks": [],
            },
        )

    async def scenario():
        client = make_client(handler)
        try:
            with pytest.raises(ValueError, match="lastUpdateId"):
                await client.get_depth_snapshot("BTCUSDT")
        finally:
            await client._client.aclose()

    run_async(scenario())


def test_rejects_invalid_depth_level():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "lastUpdateId": 100,
                "bids": [["65000.10"]],
                "asks": [],
            },
        )

    async def scenario():
        client = make_client(handler)
        try:
            with pytest.raises(ValueError, match="Invalid bids entry"):
                await client.get_depth_snapshot("BTCUSDT")
        finally:
            await client._client.aclose()

    run_async(scenario())


def test_rejects_non_object_response():
    def handler(request):
        return httpx.Response(200, json=[])

    async def scenario():
        client = make_client(handler)
        try:
            with pytest.raises(ValueError, match="JSON object"):
                await client.get_depth_snapshot("BTCUSDT")
        finally:
            await client._client.aclose()

    run_async(scenario())


def test_propagates_http_status_error():
    def handler(request):
        return httpx.Response(429, json={"code": -1003, "msg": "Too many requests"})

    async def scenario():
        client = make_client(handler)
        try:
            with pytest.raises(httpx.HTTPStatusError):
                await client.get_depth_snapshot("BTCUSDT")
        finally:
            await client._client.aclose()

    run_async(scenario())