"""Compare symbol-first scans with a time-first projection on synthetic rows."""

from __future__ import annotations

import json
import math
import os
import statistics
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx

BASELINE = "market_ads.day34_benchmark_baseline"
OPTIMIZED = "market_ads.day34_benchmark_projected"
SYMBOLS = 200
WINDOWS_PER_SYMBOL = 504
ROWS = SYMBOLS * WINDOWS_PER_SYMBOL
BATCH_SIZE = 10_000


def main() -> None:
    client = httpx.Client(
        base_url=os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123").rstrip("/"),
        auth=(
            os.getenv("CLICKHOUSE_USER", "crypto"),
            os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
        ),
        timeout=60.0,
    )
    try:
        _prepare_tables(client)
        threshold = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
        seed_started = time.perf_counter()
        _seed(client)
        seed_seconds = time.perf_counter() - seed_started
        before = _measure(client, BASELINE, threshold, 5)
        after = _measure(client, OPTIMIZED, threshold, 5)
        if any(
            before[key] != after[key]
            for key in ("result_rows", "result_trades", "result_volume")
        ):
            raise AssertionError("baseline and projection query results differ")
        ratio = (
            before["median_rows_read"] / after["median_rows_read"]
            if after["median_rows_read"]
            else None
        )
        print(
            json.dumps(
                {
                    "dataset_rows_per_table": ROWS,
                    "seed_elapsed_seconds": round(seed_seconds, 3),
                    "seed_rows_per_second_per_table": round(ROWS / seed_seconds, 2),
                    "window_filter": "all symbols, last hour",
                    "runs_per_layout": 5,
                    "before_symbol_first": before,
                    "after_time_projection": after,
                    "rows_read_reduction_factor": ratio,
                },
                indent=2,
                default=str,
            )
        )
    finally:
        try:
            _query(client, f"DROP TABLE IF EXISTS {BASELINE}")
            _query(client, f"DROP TABLE IF EXISTS {OPTIMIZED}")
        finally:
            client.close()


def _prepare_tables(client: httpx.Client) -> None:
    _query(client, f"DROP TABLE IF EXISTS {BASELINE}")
    _query(client, f"DROP TABLE IF EXISTS {OPTIMIZED}")
    columns = """
        symbol LowCardinality(String),
        window_type LowCardinality(String),
        window_start DateTime64(3, 'UTC'),
        trade_count UInt64,
        quote_volume Decimal(18, 4),
        PROJECTION by_window_start
        (SELECT symbol, window_type, window_start, trade_count, quote_volume
         ORDER BY (window_start, symbol, window_type))
    """
    _query(
        client,
        f"CREATE TABLE {BASELINE} ({columns}) ENGINE = MergeTree "
        "PARTITION BY toYYYYMM(window_start) "
        "ORDER BY (symbol, window_type, window_start)",
    )
    _query(
        client,
        f"CREATE TABLE {OPTIMIZED} ({columns}) ENGINE = MergeTree "
        "PARTITION BY toYYYYMM(window_start) "
        "ORDER BY (symbol, window_type, window_start)",
    )


def _seed(client: httpx.Client) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    for start in range(0, ROWS, BATCH_SIZE):
        rows = []
        stop = min(start + BATCH_SIZE, ROWS)
        for index in range(start, stop):
            symbol_index = index % SYMBOLS
            window_index = index // SYMBOLS
            window_start = now - timedelta(minutes=10 * (WINDOWS_PER_SYMBOL - window_index))
            rows.append(
                {
                    "symbol": f"BENCH{symbol_index:04d}USDT",
                    "window_type": "event_time",
                    "window_start": window_start.isoformat(timespec="milliseconds"),
                    "trade_count": (index % 17) + 1,
                    "quote_volume": f"{(index % 997) / 100:.4f}",
                }
            )
        body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)
        for table in (BASELINE, OPTIMIZED):
            response = client.post(
                "/",
                params={
                    "query": f"INSERT INTO {table} FORMAT JSONEachRow",
                    "input_format_json_read_numbers_as_strings": "1",
                    "date_time_input_format": "best_effort",
                },
                content=body.encode(),
                headers={"Content-Type": "application/x-ndjson"},
            )
            response.raise_for_status()


def _measure(
    client: httpx.Client, table: str, threshold: datetime, runs: int
) -> dict[str, object]:
    sql = (
        "SELECT symbol, sum(trade_count) AS trades, sum(quote_volume) AS volume "
        f"FROM {table} WHERE window_start >= toDateTime64('{threshold.isoformat()}', 3, 'UTC') "
        "GROUP BY symbol ORDER BY symbol FORMAT JSON"
    )
    settings = "SETTINGS use_query_cache = 0, max_threads = 1"
    if table == BASELINE:
        settings += ", optimize_use_projections = 0"
    else:
        settings += ", preferred_optimize_projection_name = 'by_window_start'"
    # Prime filesystem and page caches equally before collecting timed samples.
    _run_query(client, sql + " " + settings)
    samples = []
    result = None
    for _ in range(runs):
        started = time.perf_counter()
        response = _run_query(client, sql + " " + settings)
        wall_ms = (time.perf_counter() - started) * 1000
        payload = json.loads(response.text, parse_float=Decimal)
        result = payload["data"]
        samples.append(
            {
                "wall_ms": round(wall_ms, 3),
                "server_ms": round(float(payload["statistics"]["elapsed"])*1000, 3),
                "rows_read": int(payload["statistics"]["rows_read"]),
                "bytes_read": int(payload["statistics"]["bytes_read"]),
            }
        )
    return {
        "median_wall_ms": round(statistics.median(item["wall_ms"] for item in samples), 3),
        "p50_wall_ms": round(_percentile([item["wall_ms"] for item in samples], 0.50), 3),
        "p95_wall_ms": round(_percentile([item["wall_ms"] for item in samples], 0.95), 3),
        "median_server_ms": round(statistics.median(item["server_ms"] for item in samples), 3),
        "p50_server_ms": round(_percentile([item["server_ms"] for item in samples], 0.50), 3),
        "p95_server_ms": round(_percentile([item["server_ms"] for item in samples], 0.95), 3),
        "median_rows_read": int(statistics.median(item["rows_read"] for item in samples)),
        "median_bytes_read": int(statistics.median(item["bytes_read"] for item in samples)),
        "table_bytes_on_disk": _table_disk_bytes(client, table),
        "result_rows": len(result),
        "result_trades": sum(row["trades"] for row in result),
        "result_volume": sum((row["volume"] for row in result), Decimal(0)),
    }


def _table_disk_bytes(client: httpx.Client, table: str) -> int:
    response = _run_query(
        client,
        "SELECT sum(bytes_on_disk) AS bytes FROM system.parts "
        f"WHERE active AND database = 'market_ads' AND table = '{table.split('.')[-1]}' "
        "FORMAT JSONEachRow",
    )
    return int(json.loads(response.text).get("bytes") or 0)


def _percentile(values: list[float], quantile: float) -> float:
    """Return the nearest-rank percentile, including for small repeat counts."""
    if not values:
        raise ValueError("percentile requires at least one value")
    if not 0 <= quantile <= 1:
        raise ValueError("quantile must be between zero and one")
    ordered = sorted(values)
    return ordered[max(0, math.ceil(quantile * len(ordered)) - 1)]


def _run_query(client: httpx.Client, query: str) -> httpx.Response:
    response = client.post("/", params={"query": query})
    if response.is_error:
        raise RuntimeError(f"ClickHouse query failed: {response.text}")
    response.raise_for_status()
    return response


def _query(client: httpx.Client, query: str) -> None:
    response = client.post("/", params={"query": query})
    if response.is_error:
        raise RuntimeError(f"ClickHouse query failed: {response.text}")
    response.raise_for_status()


if __name__ == "__main__":
    main()
