"""Binance Spot REST client for market depth snapshots."""

from dataclasses import dataclass
from typing import Any

import httpx

BASE_URL = "https://data-api.binance.vision"
SUPPORTED_SYMBOLS = {"BTCUSDT", "ETHUSDT"}
MAX_DEPTH_LIMIT = 7500


@dataclass(frozen=True, slots=True)
class DepthSnapshot:
    """Validated Binance Spot order book snapshot."""

    symbol: str
    last_update_id: int
    bids: tuple[tuple[str, str], ...]
    asks: tuple[tuple[str, str], ...]
    used_weight: str | None = None


class BinanceRestClient:
    """Asynchronous client for Binance Spot REST market data."""

    def __init__(
        self,
        base_url: str = BASE_URL,
        timeout: float = 10.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._client = client
        self._owns_client = client is None

    async def __aenter__(self) -> "BinanceRestClient":
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
            )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    async def get_depth_snapshot(
        self,
        symbol: str,
        limit: int = 100,
    ) -> DepthSnapshot:
        """Fetch and validate an order book depth snapshot."""

        normalized_symbol = symbol.upper()

        if normalized_symbol not in SUPPORTED_SYMBOLS:
            raise ValueError(
                f"Unsupported symbol: {symbol}. "
                f"Supported symbols: {sorted(SUPPORTED_SYMBOLS)}"
            )

        if not 1 <= limit <= MAX_DEPTH_LIMIT:
            raise ValueError(
                f"limit must be between 1 and {MAX_DEPTH_LIMIT}"
            )

        if self._client is None:
            raise RuntimeError(
                "REST client is not initialized. "
                "Use 'async with BinanceRestClient()'."
            )

        response = await self._client.get(
            f"{self._base_url}/api/v3/depth",
            params={
                "symbol": normalized_symbol,
                "limit": limit,
            },
        )
        response.raise_for_status()

        payload = response.json()
        snapshot = self._parse_snapshot(
            payload,
            expected_symbol=normalized_symbol,
        )

        return DepthSnapshot(
            symbol=normalized_symbol,
            last_update_id=snapshot.last_update_id,
            bids=snapshot.bids,
            asks=snapshot.asks,
            used_weight=response.headers.get("X-MBX-USED-WEIGHT-1M"),
        )

    @staticmethod
    def _parse_snapshot(
        payload: Any,
        expected_symbol: str,
    ) -> DepthSnapshot:
        if not isinstance(payload, dict):
            raise ValueError("Snapshot response must be a JSON object")

        last_update_id = payload.get("lastUpdateId")
        if (
            isinstance(last_update_id, bool)
            or not isinstance(last_update_id, int)
            or last_update_id < 0
        ):
            raise ValueError("Invalid or missing lastUpdateId")

        bids = BinanceRestClient._parse_levels(payload.get("bids"), "bids")
        asks = BinanceRestClient._parse_levels(payload.get("asks"), "asks")

        return DepthSnapshot(
            symbol=expected_symbol,
            last_update_id=last_update_id,
            bids=bids,
            asks=asks,
        )

    @staticmethod
    def _parse_levels(
        levels: Any,
        field_name: str,
    ) -> tuple[tuple[str, str], ...]:
        if not isinstance(levels, list):
            raise ValueError(f"{field_name} must be a list")

        parsed: list[tuple[str, str]] = []

        for index, level in enumerate(levels):
            if (
                not isinstance(level, list)
                or len(level) != 2
                or not all(isinstance(value, str) for value in level)
            ):
                raise ValueError(
                    f"Invalid {field_name} entry at index {index}"
                )

            price, quantity = level
            if not price or not quantity:
                raise ValueError(
                    f"Empty price or quantity in {field_name}[{index}]"
                )

            parsed.append((price, quantity))

        return tuple(parsed)