import asyncio
import json

import pytest

from crypto_platform.clients.websocket_client import (
    BinanceWebSocketClient,
    MarketStreamMessage,
    classify_connection_error,
)


def run_async(coro):
    return asyncio.run(coro)


def make_depth_message(symbol="BTCUSDT"):
    return json.dumps(
        {
            "stream": f"{symbol.lower()}@depth@100ms",
            "data": {
                "e": "depthUpdate",
                "E": 1730000000000,
                "s": symbol,
                "U": 100,
                "u": 105,
                "b": [["65000.00", "1.5"]],
                "a": [["65001.00", "2.0"]],
            },
        }
    )


def make_trade_message(symbol="BTCUSDT"):
    return json.dumps(
        {
            "stream": f"{symbol.lower()}@trade",
            "data": {
                "e": "trade",
                "E": 1730000000000,
                "s": symbol,
                "t": 12345,
                "p": "65000.00",
                "q": "0.01",
                "T": 1730000000000,
                "m": True,
                "M": True,
            },
        }
    )


def test_default_streams_contains_four_target_streams():
    client = BinanceWebSocketClient()

    assert client.streams == (
        "btcusdt@depth@100ms",
        "btcusdt@trade",
        "ethusdt@depth@100ms",
        "ethusdt@trade",
    )


def test_builds_combined_stream_url():
    client = BinanceWebSocketClient()

    assert client.url == (
        "wss://data-stream.binance.vision:443/stream?"
        "streams=btcusdt@depth@100ms/btcusdt@trade/"
        "ethusdt@depth@100ms/ethusdt@trade"
    )


@pytest.mark.parametrize(
    "symbols",
    [
        (),
        ("BNBUSDT",),
        ("BTCUSDT", "BTCUSDT"),
    ],
)
def test_rejects_invalid_symbols(symbols):
    with pytest.raises(ValueError):
        BinanceWebSocketClient(symbols=symbols)


def test_parses_depth_message():
    raw_message = make_depth_message()

    message = BinanceWebSocketClient.parse_message(raw_message)

    assert isinstance(message, MarketStreamMessage)
    assert message.stream == "btcusdt@depth@100ms"
    assert message.event_type == "depthUpdate"
    assert message.symbol == "BTCUSDT"
    assert message.data["U"] == 100
    assert message.data["u"] == 105
    assert message.raw_payload == raw_message


def test_parses_trade_message():
    message = BinanceWebSocketClient.parse_message(make_trade_message())

    assert message.stream == "btcusdt@trade"
    assert message.event_type == "trade"
    assert message.symbol == "BTCUSDT"
    assert message.data["p"] == "65000.00"
    assert message.data["q"] == "0.01"


def test_parses_ethusdt_message():
    message = BinanceWebSocketClient.parse_message(
        make_depth_message("ETHUSDT")
    )

    assert message.symbol == "ETHUSDT"
    assert message.event_type == "depthUpdate"


def test_parses_bytes_message():
    raw_message = make_trade_message().encode("utf-8")

    message = BinanceWebSocketClient.parse_message(raw_message)

    assert message.event_type == "trade"
    assert message.symbol == "BTCUSDT"


@pytest.mark.parametrize(
    "raw_message",
    [
        "not-json",
        "[]",
        '{"data": {}}',
        '{"stream": "btcusdt@trade", "data": []}',
        '{"stream": 123, "data": {}}',
    ],
)
def test_rejects_invalid_messages(raw_message):
    with pytest.raises(ValueError):
        BinanceWebSocketClient.parse_message(raw_message)


def test_rejects_unsupported_stream_symbol():
    payload = json.dumps(
        {
            "stream": "bnbusdt@trade",
            "data": {
                "e": "trade",
                "s": "BNBUSDT",
            },
        }
    )

    with pytest.raises(ValueError, match="Unsupported stream symbol"):
        BinanceWebSocketClient.parse_message(payload)


def test_rejects_event_type_mismatch():
    payload = json.dumps(
        {
            "stream": "btcusdt@trade",
            "data": {
                "e": "depthUpdate",
                "s": "BTCUSDT",
            },
        }
    )

    with pytest.raises(ValueError, match="Unexpected event type"):
        BinanceWebSocketClient.parse_message(payload)


def test_rejects_stream_symbol_mismatch():
    payload = json.dumps(
        {
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "s": "ETHUSDT",
            },
        }
    )

    with pytest.raises(ValueError, match="Stream symbol mismatch"):
        BinanceWebSocketClient.parse_message(payload)


def test_connect_receive_and_close(monkeypatch):
    class FakeConnection:
        def __init__(self):
            self.closed = False

        async def recv(self):
            return make_trade_message()

        async def close(self):
            self.closed = True

    fake_connection = FakeConnection()
    captured = {}

    async def fake_connect(uri, **kwargs):
        captured["uri"] = uri
        captured["kwargs"] = kwargs
        return fake_connection

    async def scenario():
        monkeypatch.setattr(
            "crypto_platform.clients.websocket_client.websockets.connect",
            fake_connect,
        )

        client = BinanceWebSocketClient()

        await client.connect()

        assert captured["uri"] == client.url
        assert captured["kwargs"]["ping_interval"] == 20.0
        assert captured["kwargs"]["ping_timeout"] == 60.0

        message = await client.receive()
        assert message.event_type == "trade"

        await client.close()
        assert fake_connection.closed
        assert client._connection is None

    run_async(scenario())


def test_rejects_duplicate_connection(monkeypatch):
    class FakeConnection:
        async def close(self):
            pass

    async def fake_connect(uri, **kwargs):
        return FakeConnection()

    async def scenario():
        monkeypatch.setattr(
            "crypto_platform.clients.websocket_client.websockets.connect",
            fake_connect,
        )

        client = BinanceWebSocketClient()

        await client.connect()

        with pytest.raises(RuntimeError, match="already connected"):
            await client.connect()

        await client.close()

    run_async(scenario())


def test_receive_requires_connection():
    async def scenario():
        client = BinanceWebSocketClient()

        with pytest.raises(RuntimeError, match="not connected"):
            await client.receive()

    run_async(scenario())


def test_iter_forever_reconnects_after_network_disconnect(monkeypatch):
    class FakeConnection:
        def __init__(self, fail):
            self.fail = fail
            self.closed = False

        async def recv(self):
            if self.fail:
                raise OSError("network unavailable")
            return make_trade_message()

        async def close(self):
            self.closed = True

    connections = []

    async def fake_connect(uri, **kwargs):
        connection = FakeConnection(fail=not connections)
        connections.append(connection)
        return connection

    async def no_wait(_delay):
        return None

    async def scenario():
        monkeypatch.setattr(
            "crypto_platform.clients.websocket_client.websockets.connect",
            fake_connect,
        )
        monkeypatch.setattr(
            "crypto_platform.clients.websocket_client.asyncio.sleep", no_wait
        )
        client = BinanceWebSocketClient(reconnect_min_delay=0.01)
        messages = client.iter_forever()

        message = await anext(messages)
        assert message.event_type == "trade"
        assert len(connections) == 2
        assert connections[0].closed
        assert client.last_error_category == "network_error"

        await client.close()
        await messages.aclose()

    run_async(scenario())


def test_iter_forever_rotates_idle_connection(monkeypatch):
    class FakeConnection:
        def __init__(self, idle):
            self.closed = False
            self.idle = idle

        async def recv(self):
            if self.idle:
                await asyncio.sleep(1)
            return make_trade_message()

        async def close(self):
            self.closed = True

    connections = []

    async def fake_connect(uri, **kwargs):
        connection = FakeConnection(idle=not connections)
        connections.append(connection)
        return connection

    async def scenario():
        monkeypatch.setattr(
            "crypto_platform.clients.websocket_client.websockets.connect",
            fake_connect,
        )
        client = BinanceWebSocketClient(rotation_interval=0.01)
        messages = client.iter_forever()

        message = await asyncio.wait_for(anext(messages), timeout=1)
        assert message.event_type == "trade"
        assert len(connections) == 2
        assert connections[0].closed

        await client.close()
        await messages.aclose()

    run_async(scenario())


@pytest.mark.parametrize(
    ("error", "category"),
    [
        (OSError("network"), "network_error"),
        (TimeoutError("timeout"), "timeout"),
        (ValueError("bad payload"), "invalid_message"),
        (RuntimeError("unexpected"), "unexpected_error"),
    ],
)
def test_classifies_connection_errors(error, category):
    assert classify_connection_error(error) == category
