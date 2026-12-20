"""Reconcile committed RAW trade records with DWD source offsets and DWS/ADS."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from pydantic import ValidationError

from crypto_platform.schemas.market_data import trade_from_raw


def main() -> None:
    raw_root = Path(os.getenv("RAW_ARCHIVE_ROOT", "data/raw/archive"))
    cutoff = datetime.now(UTC) - timedelta(hours=24)
    raw, raw_positions, segment_count, invalid_candidates, archive_issues = _read_archive(
        raw_root, cutoff
    )
    client = httpx.Client(
        base_url=os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123").rstrip("/"),
        auth=(
            os.getenv("CLICKHOUSE_USER", "crypto"),
            os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
        ),
        timeout=60,
    )
    try:
        dwd_rows = _query_json_rows(
            client,
            """
SELECT symbol, trade_id, trade_time, source_topic, source_partition, source_offset
FROM market_dwd.trade_events FINAL
WHERE received_at >= now64(3, 'UTC') - INTERVAL 24 HOUR
FORMAT JSONEachRow
""",
        )
        dwd = {
            _trade_key(row["symbol"], row["trade_id"], row["trade_time"]): _position(
                row["source_topic"], row["source_partition"], row["source_offset"]
            )
            for row in dwd_rows
        }
        dws_ads = _query_json_rows(
            client,
            """
SELECT 'dws' AS layer, count() AS rows, sum(trade_count) AS trades,
       sum(base_quantity) AS base_quantity, sum(quote_volume) AS quote_volume
FROM (SELECT * FROM market_dws.trade_window_metrics FINAL)
UNION ALL
SELECT 'ads' AS layer, count() AS rows, sum(trade_count) AS trades,
       sum(base_quantity) AS base_quantity, sum(quote_volume) AS quote_volume
FROM (SELECT * FROM market_ads.trade_window_overview FINAL)
FORMAT JSONEachRow
""",
        )
        quality = _query_json_rows(
            client,
            """
SELECT issue_code, count() AS count
FROM market_ops.quality_audit FINAL
WHERE audited_at >= now64(3, 'UTC') - INTERVAL 24 HOUR
GROUP BY issue_code ORDER BY issue_code
FORMAT JSONEachRow
""",
        )
    finally:
        client.close()

    source_ranges = _source_ranges(raw_positions)
    dwd_in_archive_range = {
        key: position
        for key, position in dwd.items()
        if _position_in_ranges(position, source_ranges)
    }
    dwd_outside_archive_range = {
        key: position for key, position in dwd.items() if key not in dwd_in_archive_range
    }
    missing = sorted(raw.keys() - dwd_in_archive_range.keys())
    extra = sorted(dwd_in_archive_range.keys() - raw.keys())
    position_mismatches = [
        {
            "trade": item,
            "raw_position": raw[item][0],
            "archive_file": raw[item][1],
            "dwd_position": dwd[item],
        }
        for item in sorted(raw.keys() & dwd.keys())
        if raw[item][0] != dwd_in_archive_range[item]
    ]
    layers = {str(row["layer"]): row for row in dws_ads}
    matched = {"dws", "ads"}.issubset(layers) and all(
        str(layers["dws"][field]) == str(layers["ads"][field])
        for field in ("rows", "trades", "base_quantity", "quote_volume")
    )
    result = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "lookback_hours": 24,
        "raw_archive": {
            "root": str(raw_root),
            "valid_trade_business_keys": len(raw),
            "records_by_source": _count_positions(raw_positions),
            "committed_segments": segment_count,
            "invalid_trade_candidates_skipped": invalid_candidates,
            "issues": archive_issues,
        },
        "dwd": {
            "valid_trade_business_keys": len(dwd),
            "records_by_source": _count_positions(set(dwd.values())),
            "raw_missing_from_dwd": [
                {"trade": item, "position": raw[item][0], "archive_file": raw[item][1]}
                for item in missing[:100]
            ],
            "dwd_without_raw_archive": [
                {"trade": item, "position": dwd_in_archive_range[item]}
                for item in extra[:100]
            ],
            "outside_archive_coverage": [
                {"trade": item, "position": position}
                for item, position in list(dwd_outside_archive_range.items())[:100]
            ],
            "source_position_mismatches": position_mismatches[:100],
        },
        "dws_ads": {"matches": matched, "totals": layers},
        "quality_issues_last_24h": quality,
        "archive_coverage_ready": bool(raw),
        "passed": (
            bool(raw)
            and not archive_issues
            and not missing
            and not extra
            and not position_mismatches
            and matched
        ),
    }
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    if not result["passed"]:
        raise SystemExit(1)


def _read_archive(
    root: Path, cutoff: datetime
) -> tuple[
    dict[tuple[str, int, str], tuple[tuple[str, int, int], str]],
    set[tuple[str, int, int]],
    int,
    int,
    list[str],
]:
    trades: dict[tuple[str, int, str], tuple[tuple[str, int, int], str]] = {}
    source_positions: set[tuple[str, int, int]] = set()
    segments: set[Path] = set()
    invalid_candidates = 0
    issues: list[str] = []
    for manifest in root.rglob("manifest.jsonl"):
        for line_number, line in enumerate(
            manifest.read_text(encoding="utf-8").splitlines(), 1
        ):
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
                segment = manifest.parent / entry["file"]
                compressed = segment.read_bytes()
                if hashlib.sha256(compressed).hexdigest() != entry["sha256"]:
                    raise ValueError("checksum mismatch")
                records = [
                    json.loads(raw_line)
                    for raw_line in gzip.decompress(compressed)
                    .decode("utf-8")
                    .splitlines()
                    if raw_line
                ]
                if len(records) != int(entry["records"]):
                    raise ValueError("manifest record count mismatch")
                segments.add(segment)
                for record in records:
                    received_at = datetime.fromisoformat(
                        str(record["received_at"]).replace("Z", "+00:00")
                    )
                    if received_at < cutoff or record.get("event_type") != "trade":
                        continue
                    try:
                        payload = json.loads(record["raw_payload"])
                        event = payload.get("data", payload)
                        trade = trade_from_raw(str(record["symbol"]).upper(), event, received_at)
                        position = _position(
                            record["kafka_topic"],
                            record["kafka_partition"],
                            record["kafka_offset"],
                        )
                    except (ValueError, KeyError, TypeError, json.JSONDecodeError, ValidationError):
                        invalid_candidates += 1
                        continue
                    source_positions.add(position)
                    trades[
                        _trade_key(trade.symbol, trade.trade_id, trade.trade_time_ms)
                    ] = (position, str(segment))
            except (
                OSError,
                ValueError,
                KeyError,
                TypeError,
                json.JSONDecodeError,
                ValidationError,
            ) as error:
                issues.append(f"{manifest}:{line_number}: {type(error).__name__}: {error}")
    return trades, source_positions, len(segments), invalid_candidates, issues


def _query_json_rows(client: httpx.Client, query: str) -> list[dict[str, Any]]:
    response = client.post("/", params={"query": query})
    response.raise_for_status()
    return [json.loads(line, parse_float=Decimal) for line in response.text.splitlines() if line]


def _position(topic: Any, partition: Any, offset: Any) -> tuple[str, int, int]:
    return str(topic), int(partition), int(offset)


def _trade_key(symbol: Any, trade_id: Any, trade_time: Any) -> tuple[str, int, str]:
    if isinstance(trade_time, int):
        normalized_time = str(trade_time)
    else:
        normalized_time = datetime.fromisoformat(str(trade_time).replace("Z", "+00:00"))
        if normalized_time.tzinfo is None:
            normalized_time = normalized_time.replace(tzinfo=UTC)
        normalized_time = str(round(normalized_time.timestamp() * 1000))
    return str(symbol).upper(), int(trade_id), normalized_time


def _count_positions(positions: set[tuple[str, int, int]]) -> dict[str, int]:
    counts = Counter(f"{topic}:{partition}" for topic, partition, _ in positions)
    return dict(sorted(counts.items()))


def _source_ranges(
    positions: set[tuple[str, int, int]],
) -> dict[tuple[str, int], tuple[int, int]]:
    offsets: dict[tuple[str, int], list[int]] = {}
    for topic, partition, offset in positions:
        offsets.setdefault((topic, partition), []).append(offset)
    return {key: (min(values), max(values)) for key, values in offsets.items()}


def _position_in_ranges(
    position: tuple[str, int, int],
    ranges: dict[tuple[str, int], tuple[int, int]],
) -> bool:
    topic, partition, offset = position
    bounds = ranges.get((topic, partition))
    return bounds is not None and bounds[0] <= offset <= bounds[1]


if __name__ == "__main__":
    main()
