"""Replay archived Flink analytics JSONL rows into ClickHouse DWS/ADS."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import KafkaSourcePosition

_TRADE_TOPIC = "market.trade.aggregate"
_BOOK_TOPIC = "market.metrics"


def backfill_analytics_jsonl(
    path: str | Path,
    writer: ClickHouseAnalyticsWriter,
    *,
    batch_size: int = 250,
) -> dict[str, Any]:
    """Replay `{topic, partition, offset, value}` JSONL envelopes idempotently."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    source_path = str(Path(path))
    run_id = str(uuid4())
    started_at = _now()
    counts = {"records_read": 0, "records_written": 0, "records_rejected": 0}
    pending: list[tuple[str, dict[str, Any], KafkaSourcePosition, str]] = []
    writer.record_backfill_run(
        run_id=run_id,
        source_path=source_path,
        status="RUNNING",
        started_at=started_at,
        **counts,
    )

    try:
        with Path(path).open(encoding="utf-8") as source_file:
            for line_number, line in enumerate(source_file, start=1):
                if not line.strip():
                    continue
                counts["records_read"] += 1
                fallback = KafkaSourcePosition("analytics-backfill-file", 0, line_number)
                try:
                    envelope = json.loads(line, parse_float=Decimal)
                    topic, event, source = _decode_envelope(envelope)
                except (ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
                    writer.record_quality_issue(
                        fallback,
                        issue_code="INVALID_BACKFILL_RECORD",
                        detail=str(error),
                        raw_payload=line.rstrip("\r\n"),
                    )
                    counts["records_rejected"] += 1
                    continue
                if topic == _TRADE_TOPIC or (
                    topic == _BOOK_TOPIC and event.get("metric_type") == "trusted_book_snapshot"
                ):
                    pending.append((topic, event, source, line.rstrip("\r\n")))
                else:
                    writer.record_quality_issue(
                        source,
                        issue_code="UNSUPPORTED_BACKFILL_EVENT",
                        detail=f"Unsupported or non-persisted analytics event on {topic}",
                        raw_payload=line.rstrip("\r\n"),
                        symbol=str(event.get("symbol", "")),
                    )
                    counts["records_rejected"] += 1
                if len(pending) >= batch_size:
                    _flush(pending, writer, counts)
                    pending.clear()
        if pending:
            _flush(pending, writer, counts)
            pending.clear()
    except Exception as error:
        writer.record_backfill_run(
            run_id=run_id,
            source_path=source_path,
            status="FAILED",
            started_at=started_at,
            **counts,
            error=f"{type(error).__name__}: {error}",
        )
        raise

    writer.record_backfill_run(
        run_id=run_id,
        source_path=source_path,
        status="COMPLETED",
        started_at=started_at,
        **counts,
    )
    return {"run_id": run_id, **counts, "status": "COMPLETED"}


def _decode_envelope(
    envelope: Any,
) -> tuple[str, dict[str, Any], KafkaSourcePosition]:
    if not isinstance(envelope, dict):
        raise ValueError("backfill envelope must be a JSON object")
    topic = envelope["topic"]
    event = envelope["value"]
    if isinstance(event, str):
        event = json.loads(event, parse_float=Decimal)
    if not isinstance(event, dict):
        raise ValueError("backfill value must contain an analytics JSON object")
    source = KafkaSourcePosition(topic, envelope["partition"], envelope["offset"])
    return topic, event, source


def _flush(
    records: list[tuple[str, dict[str, Any], KafkaSourcePosition, str]],
    writer: ClickHouseAnalyticsWriter,
    counts: dict[str, int],
) -> None:
    for topic in (_TRADE_TOPIC, _BOOK_TOPIC):
        selected = [
            (event, source, raw)
            for record_topic, event, source, raw in records
            if record_topic == topic
        ]
        if not selected:
            continue
        try:
            if topic == _TRADE_TOPIC:
                written = writer.insert_trade_aggregates(
                    [(event, source) for event, source, _ in selected]
                )
            else:
                written = writer.insert_book_metrics(
                    [(event, source) for event, source, _ in selected]
                )
        except ValueError:
            written = 0
            for event, source, raw in selected:
                try:
                    if topic == _TRADE_TOPIC:
                        writer.write_trade_aggregate(event, source)
                    else:
                        writer.write_book_metrics(event, source)
                except (ValueError, TypeError, AttributeError) as error:
                    writer.record_quality_issue(
                        source,
                        issue_code="INVALID_ANALYTIC_EVENT",
                        detail=str(error),
                        raw_payload=raw,
                        symbol=str(event.get("symbol", "")),
                    )
                    counts["records_rejected"] += 1
                else:
                    written += 1
        counts["records_written"] += written


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")
