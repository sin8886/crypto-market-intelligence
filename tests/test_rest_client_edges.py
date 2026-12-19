import asyncio

import httpx
import pytest

from crypto_platform.clients.rest_client import BinanceRestClient


def run_async(coro):
    return asyncio.run(coro)


def test_propagates_timeout_exception():
    def handler(request):
        raise httpx.ReadTimeout("Simulated read timeout")

    async def scenario():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as http_client:
            client = BinanceRestClient(client=http_client)

            with pytest.raises(httpx.ReadTimeout):
                await client.get_depth_snapshot("BTCUSDT")

    run_async(scenario())


def test_propagates_invalid_json_exception():
    def handler(request):
        return httpx.Response(
            200,
            content=b'{"lastUpdateId":',
            headers={"Content-Type": "application/json"},
        )

    async def scenario():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as http_client:
            client = BinanceRestClient(client=http_client)

            with pytest.raises(ValueError):
                await client.get_depth_snapshot("BTCUSDT")

    run_async(scenario())


def test_owned_client_is_closed_after_context_exit():
    async def scenario():
        client = BinanceRestClient()

        async with client:
            assert client._client is not None
            assert not client._client.is_closed

        assert client._client is None

    run_async(scenario())


def test_injected_client_is_not_closed_after_context_exit():
    async def scenario():
        http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200,
                    json={
                        "lastUpdateId": 100,
                        "bids": [],
                        "asks": [],
                    },
                )
            )
        )
        client = BinanceRestClient(client=http_client)

        async with client:
            await client.get_depth_snapshot("BTCUSDT")

        assert not http_client.is_closed
        await http_client.aclose()

    run_async(scenario())


def test_owned_client_can_be_reopened_after_context_exit():
    async def scenario():
        client = BinanceRestClient()

        async with client:
            first_client = client._client
            assert first_client is not None

        async with client:
            second_client = client._client
            assert second_client is not None
            assert second_client is not first_client

    run_async(scenario())