"""Validate Binance REST depth snapshots using the project client."""

import asyncio
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from crypto_platform.clients.rest_client import BinanceRestClient


async def main() -> None:
    async with BinanceRestClient(timeout=15.0) as client:
        for symbol in ("BTCUSDT", "ETHUSDT"):
            snapshot = await client.get_depth_snapshot(symbol, limit=5)

            if snapshot.symbol != symbol:
                raise AssertionError(f"Unexpected symbol: {snapshot.symbol}")

            if snapshot.last_update_id <= 0:
                raise AssertionError("Invalid last_update_id")

            if len(snapshot.bids) != 5 or len(snapshot.asks) != 5:
                raise AssertionError("Expected exactly 5 bids and 5 asks")

            for price, quantity in (*snapshot.bids, *snapshot.asks):
                if Decimal(price) <= 0 or Decimal(quantity) < 0:
                    raise AssertionError("Invalid price or quantity")

            print(f"Symbol: {snapshot.symbol}")
            print(f"Last update ID: {snapshot.last_update_id}")
            print(f"Bids: {len(snapshot.bids)}")
            print(f"Asks: {len(snapshot.asks)}")
            print(f"Best bid: {snapshot.bids[0]}")
            print(f"Best ask: {snapshot.asks[0]}")
            print(f"Used weight: {snapshot.used_weight}")
            print("Result: PASS")
            print("-" * 40)


if __name__ == "__main__":
    asyncio.run(main())