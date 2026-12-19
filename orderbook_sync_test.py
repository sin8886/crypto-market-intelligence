import asyncio
import json
import time
import urllib.request
from decimal import Decimal

import websockets

SYMBOL = "BTCUSDT"
REST_URL = (
    "https://data-api.binance.vision/api/v3/depth"
    f"?symbol={SYMBOL}&limit=1000"
)
WS_URL = (
    "wss://data-stream.binance.vision:443/ws/"
    f"{SYMBOL.lower()}@depth@100ms"
)

def get_snapshot():
    request = urllib.request.Request(
        REST_URL,
        headers={"User-Agent": "crypto-orderbook-validator/1.0"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))

def apply_side(book, updates):
    for price, quantity in updates:
        price = Decimal(price)
        quantity = Decimal(quantity)

        if quantity == 0:
            book.pop(price, None)
        else:
            book[price] = quantity

def get_best(book, reverse=False):
    if not book:
        return None
    price = (max if reverse else min)(book)
    return price, book[price]

async def main():
    queue = asyncio.Queue()
    bids = {}
    asks = {}
    received = 0
    applied = 0

    async def reader(ws):
        nonlocal received
        async for raw in ws:
            event = json.loads(raw)
            await queue.put(event)
            received += 1

    print("========== ORDER BOOK SYNC TEST ==========")
    print("Symbol:", SYMBOL)

    async with websockets.connect(
        WS_URL,
        ping_interval=20,
        ping_timeout=20,
        open_timeout=15,
    ) as ws:
        reader_task = asyncio.create_task(reader(ws))

        try:
            # 1. Subscribe first; the reader buffers depth events.
            await asyncio.sleep(2)

            # 2. Fetch snapshot while WebSocket events keep buffering.
            snapshot = await asyncio.to_thread(get_snapshot)
            last_id = snapshot["lastUpdateId"]

            bids = {
                Decimal(p): Decimal(q)
                for p, q in snapshot["bids"]
                if Decimal(q) > 0
            }
            asks = {
                Decimal(p): Decimal(q)
                for p, q in snapshot["asks"]
                if Decimal(q) > 0
            }

            print("Snapshot lastUpdateId:", last_id)
            print("Snapshot bids:", len(bids))
            print("Snapshot asks:", len(asks))

            # 3. Find the first event bridging the snapshot update ID.
            while True:
                event = await asyncio.wait_for(queue.get(), timeout=15)

                if event["u"] <= last_id:
                    continue

                if event["U"] <= last_id + 1 <= event["u"]:
                    apply_side(bids, event["b"])
                    apply_side(asks, event["a"])
                    last_id = event["u"]
                    applied += 1
                    break

                if event["U"] > last_id + 1:
                    raise RuntimeError(
                        "Initial synchronization gap; retry snapshot"
                    )

            print("\nINITIAL SYNC SUCCESS")
            print("Initial update ID:", last_id)

            # 4. Maintain the book and check sequence continuity.
            start = time.monotonic()
            while time.monotonic() - start < 30:
                event = await asyncio.wait_for(queue.get(), timeout=15)

                if event["u"] <= last_id:
                    continue

                if event["U"] > last_id + 1:
                    raise RuntimeError(
                        f"UPDATE GAP: local={last_id}, "
                        f"event U={event['U']}, u={event['u']}"
                    )

                apply_side(bids, event["b"])
                apply_side(asks, event["a"])
                last_id = event["u"]
                applied += 1

                if not bids or not asks:
                    raise RuntimeError("Order book side became empty")

            best_bid = get_best(bids, reverse=True)
            best_ask = get_best(asks)

            print("\n========== FINAL RESULT ==========")
            print("Received events:", received)
            print("Applied events:", applied)
            print("Final update ID:", last_id)
            print("Best bid:", best_bid)
            print("Best ask:", best_ask)
            print("Spread:", best_ask[0] - best_bid[0])
            print("Bid levels:", len(bids))
            print("Ask levels:", len(asks))
            print("Book valid:", best_bid[0] < best_ask[0])
            print("Duration:", round(time.monotonic() - start, 2))

        finally:
            reader_task.cancel()
            await asyncio.gather(reader_task, return_exceptions=True)

asyncio.run(main())
