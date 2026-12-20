"""Per-client WebSocket subscriptions and Kafka event fan-out."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket

logger = logging.getLogger(__name__)

CHANNEL_TOPICS = {
    "trades": "market.trade.aggregate",
    "book": "market.metrics",
}
HEARTBEAT_INTERVAL = 20.0
HEARTBEAT_TIMEOUT = 10.0


@dataclass(eq=False)
class WebSocketClient:
    websocket: WebSocket
    queue: asyncio.Queue[dict[str, Any]]
    subscriptions: set[tuple[str, str]] = field(default_factory=set)
    slow: bool = False


class SubscriptionHub:
    """Fan out events to independent bounded client queues."""

    def __init__(self, queue_size: int = 64) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        self.queue_size = queue_size
        self._clients: set[WebSocketClient] = set()

    def connect(self, websocket: WebSocket) -> WebSocketClient:
        client = WebSocketClient(websocket, asyncio.Queue(self.queue_size))
        self._clients.add(client)
        return client

    def disconnect(self, client: WebSocketClient) -> None:
        self._clients.discard(client)

    def subscribe(self, client: WebSocketClient, channel: str, symbol: str) -> None:
        if channel not in CHANNEL_TOPICS:
            raise ValueError(f"unsupported channel: {channel}")
        if not _valid_symbol(symbol):
            raise ValueError("symbol must contain 5 to 20 letters or digits")
        client.subscriptions.add((channel, symbol.upper()))

    def unsubscribe(self, client: WebSocketClient, channel: str, symbol: str) -> None:
        client.subscriptions.discard((channel, symbol.upper()))

    def publish(self, channel: str, event: dict[str, Any]) -> None:
        symbol = event.get("symbol")
        if not isinstance(symbol, str):
            return
        normalized_symbol = symbol.upper()
        message = {"type": channel, "symbol": normalized_symbol, "data": event}
        for client in tuple(self._clients):
            if (channel, normalized_symbol) not in client.subscriptions:
                continue
            try:
                client.queue.put_nowait(message)
            except asyncio.QueueFull:
                # A slow client is isolated and removed by its handler. Other
                # subscriptions continue to receive events without awaiting it.
                client.slow = True

    @property
    def client_count(self) -> int:
        return len(self._clients)


class KafkaWebSocketBridge:
    """Consume analytics topics and publish decoded events to the hub."""

    def __init__(
        self,
        hub: SubscriptionHub,
        bootstrap_servers: str | None = None,
    ) -> None:
        self.hub = hub
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    async def start(self) -> None:
        if self._task is None:
            self._stopping = False
            self._task = asyncio.create_task(self._consume_forever())

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _consume_forever(self) -> None:
        from aiokafka import AIOKafkaConsumer

        while not self._stopping:
            consumer = AIOKafkaConsumer(
                *CHANNEL_TOPICS.values(),
                bootstrap_servers=self.bootstrap_servers,
                group_id=f"market-api-ws-{uuid.uuid4().hex[:12]}",
                enable_auto_commit=True,
                auto_offset_reset="latest",
            )
            started = False
            try:
                await consumer.start()
                started = True
                async for record in consumer:
                    if self._stopping:
                        break
                    channel = next(
                        (name for name, topic in CHANNEL_TOPICS.items() if topic == record.topic),
                        None,
                    )
                    if channel is None:
                        continue
                    try:
                        event = json.loads(record.value)
                    except (TypeError, json.JSONDecodeError):
                        logger.warning("Ignoring invalid JSON from Kafka topic %s", record.topic)
                        continue
                    if isinstance(event, dict):
                        if (
                            channel == "book"
                            and event.get("metric_type") != "trusted_book_snapshot"
                        ):
                            continue
                        self.hub.publish(channel, event)
            except asyncio.CancelledError:
                raise
            except Exception:
                if not self._stopping:
                    logger.exception("WebSocket Kafka bridge failed; retrying in 2 seconds")
                    await asyncio.sleep(2)
            finally:
                if started:
                    try:
                        await consumer.stop()
                    except Exception:
                        logger.exception("Failed to stop WebSocket Kafka consumer cleanly")


def _valid_symbol(symbol: str) -> bool:
    return (
        5 <= len(symbol) <= 20
        and symbol.isascii()
        and symbol.isalnum()
    )


async def serve_websocket(websocket: WebSocket, hub: SubscriptionHub) -> None:
    await websocket.accept()
    client = hub.connect(websocket)
    receive_task: asyncio.Task[dict[str, Any]] | None = asyncio.create_task(
        websocket.receive_json()
    )
    send_task: asyncio.Task[dict[str, Any]] | None = asyncio.create_task(client.queue.get())
    heartbeat_id: str | None = None
    heartbeat_sent_at = 0.0
    last_heartbeat_at = asyncio.get_running_loop().time()
    try:
        await websocket.send_json(
            {
                "type": "connected",
                "channels": list(CHANNEL_TOPICS),
                "heartbeat_interval_seconds": int(HEARTBEAT_INTERVAL),
            }
        )
        while True:
            if client.slow:
                await websocket.close(code=1013, reason="client cannot keep up")
                break

            now = asyncio.get_running_loop().time()
            if heartbeat_id is not None and now - heartbeat_sent_at > HEARTBEAT_TIMEOUT:
                await websocket.close(code=1001, reason="heartbeat timeout")
                break
            if heartbeat_id is None and now - last_heartbeat_at >= HEARTBEAT_INTERVAL:
                heartbeat_id = uuid.uuid4().hex
                heartbeat_sent_at = now
                await websocket.send_json({"type": "heartbeat", "id": heartbeat_id})

            timeout = 1.0
            done, _ = await asyncio.wait(
                {receive_task, send_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                continue
            if receive_task in done:
                try:
                    message = receive_task.result()
                except Exception:
                    break
                response = _handle_client_message(message, client, hub, heartbeat_id)
                if response is not None:
                    await websocket.send_json(response)
                    if response.get("type") == "heartbeat_ack":
                        heartbeat_id = None
                        last_heartbeat_at = asyncio.get_running_loop().time()
                receive_task = asyncio.create_task(websocket.receive_json())
            if send_task in done:
                event = send_task.result()
                await websocket.send_json(event)
                send_task = asyncio.create_task(client.queue.get())
    finally:
        hub.disconnect(client)
        for task in (receive_task, send_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (receive_task, send_task) if task is not None),
            return_exceptions=True,
        )


def _handle_client_message(
    message: Any,
    client: WebSocketClient,
    hub: SubscriptionHub,
    heartbeat_id: str | None,
) -> dict[str, Any] | None:
    if not isinstance(message, dict):
        return {"type": "error", "code": "INVALID_MESSAGE", "message": "message must be an object"}
    action = message.get("action")
    if action == "pong":
        if heartbeat_id is None or message.get("id") != heartbeat_id:
            return {"type": "error", "code": "UNEXPECTED_PONG", "message": "no matching heartbeat"}
        return {"type": "heartbeat_ack", "id": heartbeat_id}
    if action not in {"subscribe", "unsubscribe"}:
        return {
            "type": "error",
            "code": "INVALID_ACTION",
            "message": "action must be subscribe or unsubscribe",
        }
    channel = message.get("channel")
    symbol = message.get("symbol")
    if not isinstance(channel, str) or not isinstance(symbol, str):
        return {
            "type": "error",
            "code": "INVALID_SUBSCRIPTION",
            "message": "channel and symbol are required",
        }
    try:
        if action == "subscribe":
            hub.subscribe(client, channel, symbol)
        else:
            hub.unsubscribe(client, channel, symbol)
    except ValueError as error:
        return {"type": "error", "code": "INVALID_SUBSCRIPTION", "message": str(error)}
    return {
        "type": "subscription",
        "action": action,
        "channel": channel,
        "symbol": symbol.upper(),
    }
