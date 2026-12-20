"""Read committed RAW archive segments for time-bounded replay."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi import WebSocket


class ReplayArchiveError(Exception):
    """RAW archive metadata or contents are invalid."""


class ReplayRangeTooLarge(Exception):
    """A replay scan exceeds its bounded record budget."""


class RawArchiveReader:
    def __init__(self, root: str | Path, *, max_scan_records: int = 200_000) -> None:
        if max_scan_records < 1:
            raise ValueError("max_scan_records must be positive")
        self.root = Path(root)
        self.max_scan_records = max_scan_records

    def query(
        self,
        *,
        start_time: datetime,
        end_time: datetime,
        symbol: str | None = None,
        event_type: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        start = _utc(start_time)
        end = _utc(end_time)
        if start >= end:
            raise ValueError("start_time must be earlier than end_time")
        if end - start > timedelta(days=7):
            raise ValueError("RAW replay range cannot exceed 7 days")
        if not 1 <= limit <= 5000 or offset < 0:
            raise ValueError("limit must be 1 to 5000 and offset must be nonnegative")

        all_records = self._read_committed_records(start, end)
        gaps_by_position = _find_offset_gaps(all_records)
        matching: list[dict[str, Any]] = []
        for record in all_records:
            received_at = _record_time(record)
            if not start <= received_at < end:
                continue
            if symbol is not None and str(record.get("symbol", "")).upper() != symbol.upper():
                continue
            if event_type is not None and record.get("event_type") != event_type:
                continue
            position = _position(record)
            matching.append(
                {
                    "record": record,
                    "gaps_before": gaps_by_position.get(position, []),
                }
            )
        matching.sort(
            key=lambda item: (
                _record_time(item["record"]),
                str(item["record"].get("kafka_topic", "")),
                int(item["record"].get("kafka_partition", 0)),
                int(item["record"].get("kafka_offset", 0)),
            )
        )
        page = matching[offset : offset + limit]
        return {
            "start_time": start,
            "end_time": end,
            "total": len(matching),
            "total_gaps": sum(len(item["gaps_before"]) for item in matching),
            "offset": offset,
            "limit": limit,
            "has_more": offset + len(page) < len(matching),
            "next_offset": offset + len(page) if offset + len(page) < len(matching) else None,
            "events": page,
        }

    def _read_committed_records(self, start: datetime, end: datetime) -> list[dict[str, Any]]:
        if not self.root.exists():
            return []
        records: list[dict[str, Any]] = []
        records_by_position: dict[tuple[str, int, int], dict[str, Any]] = {}
        scanned_records = 0
        for manifest in sorted(self.root.rglob("manifest.jsonl")):
            date_partition = next(
                (part.removeprefix("date=") for part in manifest.parts if part.startswith("date=")),
                None,
            )
            if date_partition is not None:
                try:
                    partition_date = datetime.strptime(date_partition, "%Y-%m-%d").date()
                except ValueError as error:
                    raise ReplayArchiveError(f"invalid date partition in {manifest}") from error
                if not start.date() - timedelta(days=1) <= partition_date <= end.date():
                    continue
            try:
                entries = [
                    json.loads(line)
                    for line in manifest.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
            except (OSError, json.JSONDecodeError) as error:
                raise ReplayArchiveError(f"cannot read archive manifest {manifest}") from error
            for entry in entries:
                filename = entry.get("file") if isinstance(entry, dict) else None
                if (
                    not isinstance(filename, str)
                    or Path(filename).name != filename
                    or not filename.endswith(".jsonl.gz")
                ):
                    raise ReplayArchiveError(f"invalid segment entry in {manifest}")
                segment = manifest.parent / filename
                try:
                    compressed = segment.read_bytes()
                    if hashlib.sha256(compressed).hexdigest() != entry.get("sha256"):
                        raise ReplayArchiveError(f"checksum mismatch for {segment}")
                    with gzip.open(segment, "rt", encoding="utf-8") as source:
                        for line in source:
                            if not line.strip():
                                continue
                            record = json.loads(line)
                            if not isinstance(record, dict):
                                raise ReplayArchiveError(f"invalid record in {segment}")
                            scanned_records += 1
                            if scanned_records > self.max_scan_records:
                                raise ReplayRangeTooLarge(
                                    f"archive scan exceeds {self.max_scan_records} records; "
                                    "narrow the time range"
                                )
                            position = _position(record)
                            if position is None:
                                records.append(record)
                                continue
                            existing = records_by_position.get(position)
                            if existing is not None:
                                if existing.get("raw_payload") != record.get("raw_payload"):
                                    raise ReplayArchiveError(
                                        "conflicting payloads for Kafka source position "
                                        f"{position[0]}:{position[1]}:{position[2]}"
                                    )
                                continue
                            records_by_position[position] = record
                except (OSError, gzip.BadGzipFile, json.JSONDecodeError) as error:
                    raise ReplayArchiveError(f"cannot read archive segment {segment}") from error
        records.extend(records_by_position.values())
        return records


def _find_offset_gaps(
    records: list[dict[str, Any]],
) -> dict[tuple[str, int, int], list[dict[str, Any]]]:
    partitions: dict[tuple[str, int], list[int]] = {}
    for record in records:
        position = _position(record)
        if position is not None:
            topic, partition, offset = position
            partitions.setdefault((topic, partition), []).append(offset)
    gaps: dict[tuple[str, int, int], list[dict[str, Any]]] = {}
    for (topic, partition), offsets in partitions.items():
        previous: int | None = None
        for offset in sorted(set(offsets)):
            if previous is not None and offset > previous + 1:
                gaps[(topic, partition, offset)] = [
                    {
                        "source_topic": topic,
                        "source_partition": partition,
                        "missing_from_offset": previous + 1,
                        "missing_to_offset": offset - 1,
                        "before_offset": offset,
                    }
                ]
            previous = offset
    return gaps


def _position(record: dict[str, Any]) -> tuple[str, int, int] | None:
    topic = record.get("kafka_topic")
    partition = record.get("kafka_partition")
    offset = record.get("kafka_offset")
    if isinstance(topic, str) and isinstance(partition, int) and isinstance(offset, int):
        return topic, partition, offset
    return None


def _record_time(record: dict[str, Any]) -> datetime:
    value = record.get("received_at")
    if not isinstance(value, str):
        raise ReplayArchiveError("RAW record has no received_at timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ReplayArchiveError("RAW record has an invalid received_at timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ReplayArchiveError("RAW record received_at must include a timezone")
    return parsed.astimezone(UTC)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("replay timestamps must include a timezone")
    return value.astimezone(UTC)


async def serve_replay_websocket(websocket: WebSocket, reader: RawArchiveReader) -> None:
    await websocket.accept()
    try:
        request = await websocket.receive_json()
        if not isinstance(request, dict) or request.get("action") != "start":
            await websocket.send_json(
                {"type": "error", "code": "START_REQUIRED", "message": "send action=start first"}
            )
            await websocket.close(code=1008)
            return
        start = _parse_time(request.get("start_time"))
        end = _parse_time(request.get("end_time"))
        symbol = request.get("symbol")
        event_type = request.get("event_type")
        speed = _validate_speed(request.get("speed", 1.0))
        if symbol is not None and (not isinstance(symbol, str) or not _valid_symbol(symbol)):
            raise ValueError("symbol must contain 5 to 20 letters or digits")
        if event_type is not None and (not isinstance(event_type, str) or not event_type):
            raise ValueError("event_type must be a nonempty string")
        result = await asyncio.to_thread(
            reader.query,
            start_time=start,
            end_time=end,
            symbol=symbol,
            event_type=event_type,
            limit=5000,
            offset=0,
        )
    except (ValueError, ReplayArchiveError, ReplayRangeTooLarge) as error:
        await websocket.send_json(
            {"type": "error", "code": "INVALID_REPLAY_REQUEST", "message": str(error)}
        )
        await websocket.close(code=1008)
        return
    except Exception:
        await websocket.send_json(
            {
                "type": "error",
                "code": "REPLAY_ARCHIVE_FAILED",
                "message": "RAW archive could not be read",
            }
        )
        await websocket.close(code=1011)
        return

    events = result["events"]
    await websocket.send_json(
        {
            "type": "replay_started",
            "start_time": start.isoformat().replace("+00:00", "Z"),
            "end_time": end.isoformat().replace("+00:00", "Z"),
            "event_count": len(events),
            "total_events": result["total"],
            "gap_count": result["total_gaps"],
            "speed": speed,
            "truncated": result["has_more"],
        }
    )
    position = 0
    previous_time: datetime | None = None
    read_task: asyncio.Task[dict[str, Any]] = asyncio.create_task(websocket.receive_json())
    try:
        while position < len(events):
            record = events[position]["record"]
            current_time = _record_time(record)
            delay = (
                max(0.0, (current_time - previous_time).total_seconds())
                if previous_time is not None
                else 0.0
            )
            status, speed, seek_time, read_task = await _wait_replay_control(
                websocket, read_task, delay, speed
            )
            if status == "stop":
                break
            if status == "seek":
                position = next(
                    (
                        i
                        for i, item in enumerate(events)
                        if _record_time(item["record"]) >= seek_time
                    ),
                    len(events),
                )
                previous_time = None
                continue
            item = events[position]
            for gap in item["gaps_before"]:
                await websocket.send_json({"type": "gap", **gap})
            await websocket.send_json({"type": "raw_event", "record": item["record"]})
            previous_time = current_time
            position += 1
        await websocket.send_json(
            {"type": "replay_stopped" if position < len(events) else "replay_complete"}
        )
    finally:
        if not read_task.done():
            read_task.cancel()
            await asyncio.gather(read_task, return_exceptions=True)
        try:
            await websocket.close()
        except RuntimeError:
            pass


async def _wait_replay_control(
    websocket: WebSocket,
    read_task: asyncio.Task[dict[str, Any]],
    delay: float,
    speed: float,
) -> tuple[str, float, datetime | None, asyncio.Task[dict[str, Any]]]:
    remaining = delay
    paused = False
    loop = asyncio.get_running_loop()
    while remaining > 0 or paused or read_task.done():
        if paused:
            message = await read_task
            read_task = asyncio.create_task(websocket.receive_json())
            action = message.get("action") if isinstance(message, dict) else None
            if action == "resume":
                paused = False
                await websocket.send_json({"type": "control_ack", "action": "resume"})
            elif action == "stop":
                await websocket.send_json({"type": "control_ack", "action": "stop"})
                return "stop", speed, None, read_task
            elif action == "set_speed":
                try:
                    speed = _validate_speed(message.get("speed"))
                except ValueError as error:
                    await _send_control_error(websocket, str(error))
                else:
                    await websocket.send_json(
                        {"type": "control_ack", "action": "set_speed", "speed": speed}
                    )
            elif action == "seek":
                try:
                    seek_time = _parse_time(message.get("received_at"))
                except ValueError as error:
                    await _send_control_error(websocket, str(error))
                else:
                    await websocket.send_json({"type": "control_ack", "action": "seek"})
                    return "seek", speed, seek_time, read_task
            elif action != "pause":
                await _send_control_error(websocket, "unsupported replay control")
            continue

        if read_task.done():
            message = await read_task
            read_task = asyncio.create_task(websocket.receive_json())
            action = message.get("action") if isinstance(message, dict) else None
            if action == "pause":
                paused = True
                await websocket.send_json({"type": "control_ack", "action": "pause"})
            elif action == "stop":
                await websocket.send_json({"type": "control_ack", "action": "stop"})
                return "stop", speed, None, read_task
            elif action == "resume":
                await websocket.send_json({"type": "control_ack", "action": "resume"})
            elif action == "set_speed":
                try:
                    speed = _validate_speed(message.get("speed"))
                except ValueError as error:
                    await _send_control_error(websocket, str(error))
                else:
                    await websocket.send_json(
                        {"type": "control_ack", "action": "set_speed", "speed": speed}
                    )
            elif action == "seek":
                try:
                    seek_time = _parse_time(message.get("received_at"))
                except ValueError as error:
                    await _send_control_error(websocket, str(error))
                else:
                    await websocket.send_json({"type": "control_ack", "action": "seek"})
                    return "seek", speed, seek_time, read_task
            else:
                await _send_control_error(websocket, "unsupported replay control")
            continue

        started = loop.time()
        try:
            await asyncio.wait_for(asyncio.shield(read_task), timeout=remaining / speed)
        except TimeoutError:
            return "play", speed, None, read_task
        remaining = max(0.0, remaining - (loop.time() - started) * speed)
    return "play", speed, None, read_task


async def _send_control_error(websocket: WebSocket, message: str) -> None:
    await websocket.send_json(
        {"type": "error", "code": "INVALID_REPLAY_CONTROL", "message": message}
    )


def _parse_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("time must be an ISO-8601 string with timezone")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("time must be a valid ISO-8601 timestamp") from error
    return _utc(parsed)


def _validate_speed(value: Any) -> float:
    if isinstance(value, bool):
        raise ValueError("speed must be between 0.1 and 100")
    try:
        speed = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError("speed must be between 0.1 and 100") from error
    if not 0.1 <= speed <= 100:
        raise ValueError("speed must be between 0.1 and 100")
    return speed


def _valid_symbol(symbol: str) -> bool:
    return 5 <= len(symbol) <= 20 and symbol.isascii() and symbol.isalnum()
