"""Idempotent Polars batch normalization from immutable RAW to DWD."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from crypto_platform.schemas.market_data import DWD_SCHEMA_VERSION


def _read_raw(path: Path) -> pl.DataFrame:
    if path.suffix == ".gz":
        with gzip.open(path, "rb") as source:
            return pl.read_ndjson(source)
    return pl.read_ndjson(path)


def _reason_code(error: Exception) -> str:
    message = str(error).lower()
    if "unsupported event type" in message:
        return "UNSUPPORTED_EVENT_TYPE"
    if "received_at" in message or "isoformat" in message:
        return "INVALID_RECEIVED_AT"
    if isinstance(error, KeyError):
        return "MISSING_REQUIRED_FIELD"
    if isinstance(error, json.JSONDecodeError):
        return "INVALID_RAW_JSON"
    if isinstance(error, (TypeError, ValueError)):
        return "INVALID_EVENT_VALUE"
    return "PROCESSING_ERROR"


def process_raw_file(source: str | Path, output_dir: str | Path) -> dict[str, Any]:
    """Normalize one JSONL archive without modifying it; repeat runs overwrite outputs."""
    source_path = Path(source)
    target_dir = Path(output_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    source_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    frame = _read_raw(source_path)
    rows = frame.to_dicts()

    normalized: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    duplicate_count = 0

    for index, raw in enumerate(rows):
        try:
            event = json.loads(raw["raw_payload"])
            event_type = event["e"]
            symbol = str(event["s"]).upper()
            received_at = datetime.fromisoformat(
                raw["received_at"].replace("Z", "+00:00")
            ).astimezone(UTC).isoformat()
            if event_type == "trade":
                key = (symbol, f"trade:{event['t']}")
                dwd = {
                    "schema_version": DWD_SCHEMA_VERSION,
                    "symbol": symbol,
                    "event_type": "trade",
                    "trade_id": int(event["t"]),
                    "price": str(event["p"]),
                    "quantity": str(event["q"]),
                    "trade_time_ms": int(event["T"]),
                    "exchange_event_time_ms": int(event["E"]),
                    "buyer_is_market_maker": bool(event["m"]),
                    "received_at": received_at,
                    "raw_payload": raw["raw_payload"],
                }
            elif event_type == "depthUpdate":
                key = (
                    symbol,
                    f"depth:{event['U']}:{event['u']}:{raw['raw_payload']}",
                )
                dwd = {
                    "schema_version": DWD_SCHEMA_VERSION,
                    "symbol": symbol,
                    "event_type": "depthUpdate",
                    "first_update_id": int(event["U"]),
                    "final_update_id": int(event["u"]),
                    "exchange_event_time_ms": int(event["E"]),
                    "received_at": received_at,
                    "bids": json.dumps(event["b"], separators=(",", ":")),
                    "asks": json.dumps(event["a"], separators=(",", ":")),
                    "raw_payload": raw["raw_payload"],
                }
            else:
                raise ValueError(f"unsupported event type: {event_type}")
            dwd["is_duplicate"] = key in seen
            if dwd["is_duplicate"]:
                duplicate_count += 1
            seen.add(key)
            normalized.append(dwd)
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            quarantined.append(
                {
                    "source_file": source_path.name,
                    "source_row": index,
                    "reason_code": _reason_code(error),
                    "error": str(error),
                    "raw_record": raw,
                }
            )

    source_id = source_path.stem.removesuffix(".jsonl")
    quarantine_path = target_dir / f"{source_id}.quarantine.jsonl"
    report_path = target_dir / f"{source_id}.processing.json"
    csv_report_path = target_dir / f"{source_id}.quality.csv"

    # Partition once per input batch to avoid one-file-per-row small-file growth.
    dwd_files: list[dict[str, Any]] = []
    if normalized:
        grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for row in normalized:
            received = datetime.fromisoformat(row["received_at"])
            key = (received.strftime("%Y-%m-%d"), row["symbol"], row["event_type"])
            grouped.setdefault(key, []).append(row)
        for (date_part, symbol, event_type), partition_rows in grouped.items():
            partition = (
                target_dir / f"date={date_part}" / f"symbol={symbol}"
                / f"event_type={event_type}"
            )
            partition.mkdir(parents=True, exist_ok=True)
            dwd_path = partition / f"{source_id}.parquet"
            temp_path = partition / f".{source_id}.parquet.tmp"
            pl.DataFrame(partition_rows, infer_schema_length=None).write_parquet(
                temp_path, compression="zstd"
            )
            temp_path.replace(dwd_path)
            readback = pl.read_parquet(dwd_path)
            expected = len(partition_rows)
            if readback.height != expected:
                raise RuntimeError("Parquet readback row count mismatch")
            dwd_files.append(
                {
                    "file": str(dwd_path.relative_to(target_dir)).replace("\\", "/"),
                    "sha256": hashlib.sha256(dwd_path.read_bytes()).hexdigest(),
                    "rows": expected,
                    "bytes": dwd_path.stat().st_size,
                    "compression": "zstd",
                }
            )
    else:
        dwd_files = []
    quarantine_text = "".join(
        json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n"
        for item in quarantined
    )
    quarantine_path.write_text(quarantine_text, encoding="utf-8")
    event_counts: dict[str, int] = {}
    duplicate_counts: dict[str, int] = {}
    for row in normalized:
        kind = row["event_type"]
        event_counts[kind] = event_counts.get(kind, 0) + 1
        if row["is_duplicate"]:
            duplicate_counts[kind] = duplicate_counts.get(kind, 0) + 1
    reason_counts: dict[str, int] = {}
    for item in quarantined:
        code = item["reason_code"]
        reason_counts[code] = reason_counts.get(code, 0) + 1
    report = {
        "source_file": source_path.name,
        "source_sha256": source_hash,
        "raw_rows": len(rows),
        "normalized_rows": len(normalized),
        "duplicate_rows_marked": duplicate_count,
        "quarantined_rows": len(quarantined),
        "row_count_reconciled": len(rows)
        == len(normalized) + len(quarantined),
        "event_counts": event_counts,
        "duplicate_counts": duplicate_counts,
        "reason_code_counts": reason_counts,
        "dwd_files": dwd_files,
        "dwd_row_count_reconciled": sum(item["rows"] for item in dwd_files)
        == len(normalized),
        "quarantine_file": quarantine_path.name,
        "schema_version": DWD_SCHEMA_VERSION,
    }
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    manifest_path = target_dir / "manifest.jsonl"
    entries = []
    if manifest_path.exists():
        entries = [
            json.loads(line)
            for line in manifest_path.read_text(encoding="utf-8").splitlines()
            if line
        ]
    entries = [
        entry
        for entry in entries
        if entry.get("source_file") != source_path.name
    ]
    entries.append(
        {
            "source_file": source_path.name,
            "source_sha256": source_hash,
            "dwd_files": dwd_files,
            "normalized_rows": len(normalized),
            "quarantined_rows": len(quarantined),
            "schema_version": DWD_SCHEMA_VERSION,
        }
    )
    manifest_tmp = manifest_path.with_suffix(".jsonl.tmp")
    manifest_tmp.write_text(
        "".join(json.dumps(entry, separators=(",", ":")) + "\n" for entry in entries),
        encoding="utf-8",
    )
    os.replace(manifest_tmp, manifest_path)
    with csv_report_path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["metric", "event_type_or_reason", "count"])
        writer.writerow(["raw_rows", "all", len(rows)])
        writer.writerow(["normalized_rows", "all", len(normalized)])
        writer.writerow(["quarantined_rows", "all", len(quarantined)])
        for kind, count in sorted(event_counts.items()):
            writer.writerow(["normalized_event_count", kind, count])
        for kind, count in sorted(duplicate_counts.items()):
            writer.writerow(["duplicate_count", kind, count])
        for code, count in sorted(reason_counts.items()):
            writer.writerow(["reason_code_count", code, count])
    return report
