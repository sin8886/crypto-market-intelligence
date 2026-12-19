"""Validate live Binance Spot WebSocket streams."""

import asyncio
from collections import Counter

from crypto_platform.clients.websocket_client import BinanceWebSocketClient


async def main() -> None:
    counts: Counter[str] = Counter()
    duration = 20

    print(f"Connecting to Binance WebSocket for up to {duration}s...")

    try:
        async with BinanceWebSocketClient() as client:
            print("Connected.")
            print("Target streams:")

            for stream in client.streams:
                print(f"  - {stream}")

            async with asyncio.timeout(duration):
                async for message in client:
                    counts[message.stream] += 1

                    if len(counts) == len(client.streams):
                        break

    except TimeoutError:
        print(f"\nReceive timeout after {duration}s.")

    print("\nReceived message counts:")

    for stream in (
        "btcusdt@depth@100ms",
        "btcusdt@trade",
        "ethusdt@depth@100ms",
        "ethusdt@trade",
    ):
        print(f"  {stream}: {counts[stream]}")

    missing = [
        stream
        for stream in (
            "btcusdt@depth@100ms",
            "btcusdt@trade",
            "ethusdt@depth@100ms",
            "ethusdt@trade",
        )
        if counts[stream] == 0
    ]

    if missing:
        raise RuntimeError(f"Missing stream messages: {missing}")

    print("\nWebSocket validation passed.")


if __name__ == "__main__":
    asyncio.run(main())