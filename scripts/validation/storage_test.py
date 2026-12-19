from __future__ import annotations

import asyncio
import csv
import json
import os
import resource
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import websockets

DURATION = int(os.getenv("CAPTURE_DURATION_SECONDS", "1800"))
QUEUE_LIMIT = 20000
BATCH_SIZE = 2000
SAMPLE_INTERVAL = 10
MAX_BACKOFF = 30

STREAMS = (
    "btcusdt@depth@100ms",
    "btcusdt@trade",
    "ethusdt@depth@100ms",
    "ethusdt@trade",
)

URL = "wss://data-stream.binance.vision:443/stream?streams=" + "/".join(STREAMS)

RUN_ID = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
OUT_DIR = Path("data/raw/validation") / f"run_{RUN_ID}"


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def record_connected_elapsed(
    connection_start: float,
    connected_duration: float,
    session: dict[str, Any],
    now: float | None = None,
) -> tuple[float, float]:
    """Add the final connected interval to run and session totals."""
    elapsed = max(0.0, (time.monotonic() if now is None else now) - connection_start)
    return connected_duration + elapsed, session["connected_seconds"] + elapsed


async def shutdown_writer(
    queue: asyncio.Queue,
    writer_task: asyncio.Task,
    errors: list[str],
    enqueue_timeout: float = 10,
    drain_timeout: float = 60,
) -> None:
    """Stop the writer without waiting indefinitely on a dead consumer."""
    if not writer_task.done():
        put_task = asyncio.create_task(queue.put(None))
        done, _ = await asyncio.wait(
            {put_task, writer_task},
            timeout=enqueue_timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )

        if writer_task in done and not put_task.done():
            put_task.cancel()
            await asyncio.gather(put_task, return_exceptions=True)
        elif put_task not in done:
            put_task.cancel()
            await asyncio.gather(put_task, return_exceptions=True)
            errors.append("Writer shutdown timed out while enqueueing sentinel")
            writer_task.cancel()
            await asyncio.gather(writer_task, return_exceptions=True)
            return
        else:
            await put_task

        if not writer_task.done():
            join_task = asyncio.create_task(queue.join())
            done, _ = await asyncio.wait(
                {join_task, writer_task},
                timeout=drain_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if writer_task in done and not join_task.done():
                join_task.cancel()
                await asyncio.gather(join_task, return_exceptions=True)
            elif join_task not in done:
                join_task.cancel()
                await asyncio.gather(join_task, return_exceptions=True)
                errors.append("Writer shutdown timed out while draining queue")
                writer_task.cancel()
                await asyncio.gather(writer_task, return_exceptions=True)
                return
            else:
                await join_task

        if not writer_task.done():
            try:
                await asyncio.wait_for(writer_task, timeout=drain_timeout)
            except TimeoutError:
                errors.append("Writer shutdown timed out while closing writer")
                writer_task.cancel()
                await asyncio.gather(writer_task, return_exceptions=True)

    result = await asyncio.gather(writer_task, return_exceptions=True)
    for item in result:
        if isinstance(item, BaseException) and not isinstance(item, asyncio.CancelledError):
            errors.append(f"Writer: {type(item).__name__}: {item}")


def process_memory() -> dict[str, float]:
    values: dict[str, float] = {}
    try:
        with open("/proc/self/status", encoding="utf-8") as file:
            for line in file:
                if line.startswith(("VmRSS:", "VmHWM:")):
                    key, value, *_ = line.split()
                    values[key.rstrip(":")] = int(value) / 1024
    except OSError:
        pass
    return values


def system_memory_available() -> float | None:
    try:
        with open("/proc/meminfo", encoding="utf-8") as file:
            for line in file:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return None


def stream_paths(output_dir: Path) -> dict[str, Path]:
    return {stream: output_dir / f"{stream.replace('@', '_')}.jsonl" for stream in STREAMS}


def reconcile_jsonl(
    output_dir: Path,
    expected_counts: Counter | dict[str, int],
) -> dict[str, Any]:
    paths = stream_paths(output_dir)
    results: dict[str, Any] = {}
    malformed_lines: list[dict[str, Any]] = []
    discrepancies: list[dict[str, Any]] = []

    for stream, path in paths.items():
        records = 0
        invalid = 0
        if path.exists():
            with path.open("rb") as file:
                for line_number, line in enumerate(file, start=1):
                    if not line.strip():
                        continue
                    try:
                        json.loads(line)
                        records += 1
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        invalid += 1
                        malformed_lines.append(
                            {
                                "file": path.name,
                                "line": line_number,
                            }
                        )

        expected = int(expected_counts.get(stream, 0))
        result = {
            "exists": path.is_file(),
            "records": records,
            "expected_records": expected,
            "invalid_lines": invalid,
            "count_matches": records == expected,
            "valid": path.is_file() and invalid == 0 and records == expected,
        }
        results[path.name] = result

        if not path.is_file() or records != expected:
            discrepancies.append(
                {
                    "stream": stream,
                    "file": path.name,
                    "expected_records": expected,
                    "actual_records": records,
                    "exists": path.is_file(),
                }
            )

    return {
        "passed": (
            all(item["valid"] for item in results.values())
            and not malformed_lines
            and not discrepancies
        ),
        "files": results,
        "malformed_lines": malformed_lines,
        "discrepancies": discrepancies,
    }


def validate_jsonl(
    paths: dict[str, Path],
    expected_counts: Counter | dict[str, int],
) -> dict[str, Any]:
    """Backward-compatible per-file JSONL validation."""
    result = reconcile_jsonl(
        next(iter(paths.values())).parent if paths else Path("."),
        expected_counts,
    )
    return result["files"]


async def writer(
    queue: asyncio.Queue,
    output_dir: Path,
    counts: Counter | dict[str, int],
    stats: dict[str, Any],
) -> None:
    """Persist queued records to one JSONL file per stream.

    A None item is the shutdown sentinel. Every retrieved queue item,
    including the sentinel, receives exactly one task_done() call.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    handles: dict[str, Any] = {}
    failure: BaseException | None = None
    last_fsync = time.monotonic()

    try:
        for stream, path in stream_paths(output_dir).items():
            handles[stream] = path.open("ab", buffering=1024 * 1024)

        while True:
            item = await queue.get()
            if item is None:
                queue.task_done()
                break

            batch = [item]
            sentinel_received = False
            while len(batch) < BATCH_SIZE:
                try:
                    next_item = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if next_item is None:
                    sentinel_received = True
                    break
                batch.append(next_item)

            try:
                grouped: dict[str, list[bytes]] = {stream: [] for stream in STREAMS}
                for record in batch:
                    stream = record["stream"]
                    if stream not in grouped:
                        raise ValueError(f"Unexpected stream in writer: {stream}")
                    line = (
                        json.dumps(
                            record,
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ).encode("utf-8")
                        + b"\n"
                    )
                    grouped[stream].append(line)

                for stream, lines in grouped.items():
                    if not lines:
                        continue
                    payload = b"".join(lines)
                    handles[stream].write(payload)
                    stats["bytes_written"] = stats.get("bytes_written", 0) + len(payload)
                    counts[stream] = counts.get(stream, 0) + len(lines)

                stats["writer_batches"] = stats.get("writer_batches", 0) + 1

                if time.monotonic() - last_fsync >= 10:
                    for handle in handles.values():
                        handle.flush()
                        os.fsync(handle.fileno())
                    last_fsync = time.monotonic()
            finally:
                for _ in batch:
                    queue.task_done()

            if sentinel_received:
                queue.task_done()
                break

    except BaseException as exc:
        failure = exc
        stats["writer_error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        close_errors: list[BaseException] = []
        for handle in handles.values():
            try:
                handle.flush()
                os.fsync(handle.fileno())
            except BaseException as exc:
                close_errors.append(exc)
            finally:
                try:
                    handle.close()
                except BaseException as exc:
                    close_errors.append(exc)

        if failure is None and close_errors:
            stats["writer_error"] = f"{type(close_errors[0]).__name__}: {close_errors[0]}"
            raise close_errors[0]


async def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=False)
    queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_LIMIT)
    counts: Counter = Counter()
    writer_counts: Counter = Counter()
    stats: dict[str, Any] = {
        "bytes_written": 0,
        "queue_peak": 0,
        "writer_batches": 0,
        "writer_error": None,
    }
    stop = asyncio.Event()
    paths = stream_paths(OUT_DIR)
    metrics_path = OUT_DIR / "resource_metrics.csv"
    summary_path = OUT_DIR / "summary.json"
    sessions_path = OUT_DIR / "sessions.json"

    started_at = utc_now()
    start_mono = time.monotonic()
    connected_duration = 0.0
    sessions: list[dict[str, Any]] = []
    errors: list[str] = []
    recoverable_disconnects: list[str] = []
    attempt = 0
    writer_task: asyncio.Task | None = None
    metrics_file = None
    last_sample_time = start_mono
    usage = resource.getrusage(resource.RUSAGE_SELF)
    previous_cpu_time = usage.ru_utime + usage.ru_stime

    async def receiver(ws: Any, session: dict[str, Any]) -> None:
        while not stop.is_set():
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=5)
            except TimeoutError:
                continue

            received_at = utc_now()
            event = json.loads(raw)
            stream = event.get("stream")
            if stream not in STREAMS:
                raise ValueError(f"Unexpected stream: {stream}")

            record = {
                "received_at_utc": received_at,
                "connection_id": session["connection_id"],
                "stream": stream,
                "raw_payload": raw,
            }

            while not stop.is_set():
                if writer_task is not None and writer_task.done():
                    await writer_task
                    raise RuntimeError("Writer stopped unexpectedly")
                try:
                    await asyncio.wait_for(queue.put(record), timeout=1)
                    break
                except TimeoutError:
                    continue
            else:
                return

            counts[stream] += 1
            stats["queue_peak"] = max(stats["queue_peak"], queue.qsize())

    writer_task = asyncio.create_task(writer(queue, OUT_DIR, writer_counts, stats))

    def sample_metrics(metrics: Any) -> None:
        nonlocal last_sample_time, previous_cpu_time
        now = time.monotonic()
        usage_now = resource.getrusage(resource.RUSAGE_SELF)
        cpu_time = usage_now.ru_utime + usage_now.ru_stime
        wall_delta = now - last_sample_time
        cpu_delta = cpu_time - previous_cpu_time
        cpu_percent = cpu_delta / wall_delta * 100 if wall_delta > 0 else 0
        memory = process_memory()
        metrics.writerow(
            [
                round(now - start_mono, 2),
                round(connected_duration, 2),
                round(cpu_percent, 2),
                round(memory.get("VmRSS", 0), 2),
                round(memory.get("VmHWM", 0), 2),
                round(system_memory_available() or 0, 2),
                queue.qsize(),
                sum(counts.values()),
                stats["bytes_written"],
            ]
        )
        metrics_file.flush()
        print(
            f"[wall={now - start_mono:.0f}s] "
            f"[connected={connected_duration:.1f}s] "
            f"events={sum(counts.values())} queue={queue.qsize()} "
            f"written={stats['bytes_written'] / 1024**2:.2f} MiB "
            f"RSS={memory.get('VmRSS', 0):.1f} MiB",
            flush=True,
        )
        last_sample_time = now
        previous_cpu_time = cpu_time

    fatal_error: str | None = None
    try:
        metrics_file = metrics_path.open("w", newline="", encoding="utf-8")
        metrics = csv.writer(metrics_file)
        metrics.writerow(
            [
                "wall_elapsed_seconds",
                "connected_duration_seconds",
                "cpu_percent_one_core_equivalent",
                "process_rss_mb",
                "process_peak_rss_mb",
                "system_available_mb",
                "queue_size",
                "total_events_received",
                "bytes_written",
            ]
        )

        backoff = 1.0
        while connected_duration < DURATION:
            if writer_task.done():
                await writer_task
                raise RuntimeError("Writer stopped unexpectedly")

            attempt += 1
            session = {
                "connection_id": str(uuid.uuid4()),
                "attempt": attempt,
                "attempted_at_utc": utc_now(),
                "connected_at_utc": None,
                "disconnected_at_utc": None,
                "connected_seconds": 0.0,
                "disconnect_reason": None,
            }
            sessions.append(session)

            try:
                async with websockets.connect(
                    URL,
                    ping_interval=20,
                    ping_timeout=20,
                    open_timeout=15,
                    close_timeout=10,
                    max_queue=2048,
                ) as ws:
                    session["connected_at_utc"] = utc_now()
                    connection_start = time.monotonic()
                    backoff = 1.0
                    print(f"CONNECTED session={attempt}", flush=True)
                    reader_task = asyncio.create_task(receiver(ws, session))

                    try:
                        while connected_duration < DURATION:
                            if reader_task.done():
                                await reader_task
                                break
                            await asyncio.sleep(1)
                            now = time.monotonic()
                            elapsed = now - connection_start
                            connected_duration += elapsed
                            session["connected_seconds"] += elapsed
                            connection_start = now

                            if now - last_sample_time >= SAMPLE_INTERVAL:
                                sample_metrics(metrics)
                    finally:
                        # Include the final partial interval before the socket closes.
                        connected_duration, session["connected_seconds"] = record_connected_elapsed(
                            connection_start,
                            connected_duration,
                            session,
                        )

                        if not reader_task.done():
                            reader_task.cancel()
                        reader_result = await asyncio.gather(
                            reader_task,
                            return_exceptions=True,
                        )
                        for result in reader_result:
                            if isinstance(result, BaseException) and not isinstance(
                                result, asyncio.CancelledError
                            ):
                                raise result

                    session["disconnected_at_utc"] = utc_now()
                    session["disconnect_reason"] = "Connection closed"

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                session["disconnected_at_utc"] = utc_now()
                session["disconnect_reason"] = f"{type(exc).__name__}: {exc}"
                recoverable_disconnects.append(session["disconnect_reason"])
                print(
                    "DISCONNECTED:",
                    session["disconnect_reason"],
                    flush=True,
                )
                if connected_duration < DURATION:
                    print(f"Reconnecting in {backoff:.1f}s", flush=True)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, MAX_BACKOFF)

    except asyncio.CancelledError:
        raise
    except Exception as exc:
        fatal_error = f"{type(exc).__name__}: {exc}"
        errors.append(f"Fatal: {fatal_error}")
    finally:
        stop.set()
        if writer_task is not None:
            await shutdown_writer(queue, writer_task, errors)

        if metrics_file is not None:
            metrics_file.close()

    ended_at = utc_now()
    actual_duration = time.monotonic() - start_mono
    final_memory = process_memory()
    file_sizes = {path.name: path.stat().st_size for path in paths.values() if path.exists()}
    reconciliation = reconcile_jsonl(OUT_DIR, writer_counts)
    total_bytes = sum(file_sizes.values())
    all_streams_seen = all(counts[stream] > 0 for stream in STREAMS)
    writer_counts_match = all(counts[stream] == writer_counts[stream] for stream in STREAMS)

    acceptance = {
        "connected_duration_at_least_requested": connected_duration >= DURATION,
        "all_four_streams_received": all_streams_seen,
        "all_jsonl_files_valid": reconciliation["passed"],
        "received_and_persisted_counts_match": writer_counts_match,
        "writer_finished": (
            writer_task is not None
            and writer_task.done()
            and not writer_task.cancelled()
            and writer_task.exception() is None
        ),
        "no_fatal_errors": fatal_error is None and stats["writer_error"] is None,
    }

    summary = {
        "run_id": RUN_ID,
        "started_at_utc": started_at,
        "ended_at_utc": ended_at,
        "requested_connected_duration_seconds": DURATION,
        "wall_clock_duration_seconds": round(actual_duration, 2),
        "connected_duration_seconds": round(connected_duration, 2),
        "connection_attempts": attempt,
        "sessions": sessions,
        "recoverable_disconnects": recoverable_disconnects,
        "stream_counts_received": dict(counts),
        "stream_counts_persisted": dict(writer_counts),
        "total_events_received": sum(counts.values()),
        "events_per_connected_second": (
            round(sum(counts.values()) / connected_duration, 2) if connected_duration else 0
        ),
        "file_sizes_bytes": file_sizes,
        "total_bytes": total_bytes,
        "total_mib": round(total_bytes / 1024**2, 2),
        "average_write_mib_per_wall_second": (
            round(total_bytes / actual_duration / 1024**2, 4) if actual_duration else 0
        ),
        "writer_batches": stats["writer_batches"],
        "writer_error": stats["writer_error"],
        "queue_peak": stats["queue_peak"],
        "queue_capacity": QUEUE_LIMIT,
        "process_memory_final_mb": final_memory.get("VmRSS"),
        "process_memory_peak_mb": final_memory.get("VmHWM"),
        "jsonl_reconciliation": reconciliation,
        "acceptance": acceptance,
        "passed": all(acceptance.values()),
        "errors": errors,
    }

    sessions_path.write_text(
        json.dumps(sessions, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    summary_path.write_text(
        json.dumps(summary, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    print("\n========== FINAL SUMMARY ==========")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print("\nResults directory:", OUT_DIR.resolve())


if __name__ == "__main__":
    asyncio.run(main())
