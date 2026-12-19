import asyncio
import json
import time

import websockets

URL = (
    "wss://data-stream.binance.vision:443/stream"
    "?streams=btcusdt@depth@100ms/"
    "btcusdt@trade/"
    "ethusdt@depth@100ms/"
    "ethusdt@trade"
)

async def main():
    counts = {}
    start = time.monotonic()

    print("Connecting to Binance...", flush=True)

    async with websockets.connect(
        URL,
        ping_interval=20,
        ping_timeout=20,
        open_timeout=15,
    ) as ws:
        print("CONNECTED", flush=True)

        while time.monotonic() - start < 60:
            raw = await asyncio.wait_for(ws.recv(), timeout=15)
            msg = json.loads(raw)
            stream = msg["stream"]
            counts[stream] = counts.get(stream, 0) + 1

    print("\n========== RESULTS ==========")
    print("Duration:", round(time.monotonic() - start, 2))

    for stream, count in sorted(counts.items()):
        print(f"{stream}: {count}")

asyncio.run(main())
