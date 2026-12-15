import asyncio
import csv
import json
import os
import resource
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import websockets

DURATION = 1800
QUEUE_LIMIT = 20000
BATCH_SIZE = 2000
SAMPLE_INTERVAL = 10

STREAMS = [
    "btcusdt@depth@100ms",
    "btcusdt@trade",
    "ethusdt@depth@100ms",
    "ethusdt@trade",
]

URL = (
    "wss://data-stream.binance.vision:443/stream"
    "?streams=" + "/".join(STREAMS)
)

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
OUT_DIR = Path("data/raw/validation") / f"run_{RUN_ID}"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def process_memory():
    values = {}

    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith(("VmRSS:", "VmHWM:")):
                    key, value, *_ = line.split()
                    values[key.rstrip(":")] = int(value) / 1024
    except OSError:
        pass

    return values


def system_memory_available():
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass

    return None


async def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    queue = asyncio.Queue(maxsize=QUEUE_LIMIT)
    counts = Counter()
    stats = {"bytes_written": 0, "queue_peak": 0}
    stop = asyncio.Event()

    metrics_path = OUT_DIR / "resource_metrics.csv"
    summary_path = OUT_DIR / "summary.json"

    started_at = utc_now()
    start = time.monotonic()
    last_sample_time = start
    last_cpu = resource.getrusage(resource.RUSAGE_SELF)
    previous_cpu_time = last_cpu.ru_utime + last_cpu.ru_stime

    error = None
    writer_task = None
    reader_task = None

    async def receiver(ws):
        while not stop.is_set():
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=5)
            except asyncio.TimeoutError:
                continue

            received_at = utc_now()
            event = json.loads(raw)
            stream = event.get("stream", "unknown")

            if stream not in STREAMS:
                raise ValueError(f"Unexpected stream: {stream}")

            record = {
                "received_at_utc": received_at,
                "stream": stream,
                "raw_payload": raw,
            }

            await queue.put(record)
            counts[stream] += 1
            stats["queue_peak"] = max(
                stats["queue_peak"], queue.qsize()
            )

    async def writer():
        handles = {
            stream: open(
                OUT_DIR / (stream.replace("@", "_") + ".jsonl"),
                "ab",
                buffering=1024 * 1024,
            )
            for stream in STREAMS
        }

        last_fsync = time.monotonic()

        try:
            while True:
                try:
                    item = await asyncio.wait_for(
                        queue.get(), timeout=1
                    )
                except asyncio.TimeoutError:
                    continue

                if item is None:
                    break

                batch = [item]
                sentinel_received = False

                while len(batch) < BATCH_SIZE:
                    try:
                        item = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break

                    if item is None:
                        sentinel_received = True
                        break

                    batch.append(item)

                grouped = {stream: [] for stream in STREAMS}

                for record in batch:
                    stream = record["stream"]
                    line = (
                        json.dumps(
                            record,
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ).encode("utf-8") + b"\n"
                    )
                    grouped[stream].append(line)

                for stream, lines in grouped.items():
                    if lines:
                        payload = b"".join(lines)
                        handles[stream].write(payload)
                        handles[stream].flush()
                        stats["bytes_written"] += len(payload)

                if time.monotonic() - last_fsync >= 10:
                    for handle in handles.values():
                        os.fsync(handle.fileno())
                    last_fsync = time.monotonic()

                if sentinel_received:
                    break

        finally:
            for handle in handles.values():
                handle.flush()
                os.fsync(handle.fileno())
                handle.close()

    metrics_file = open(
        metrics_path, "w", newline="", encoding="utf-8"
    )
    metrics = csv.writer(metrics_file)
    metrics.writerow([
        "elapsed_seconds",
        "cpu_percent_one_core_equivalent",
        "process_rss_mb",
        "process_peak_rss_mb",
        "system_available_mb",
        "queue_size",
        "total_events",
        "bytes_written",
    ])

    print("========== STORAGE TEST ==========")
    print("Duration:", DURATION, "seconds")
    print("Output:", OUT_DIR.resolve())
    print("Connecting to Binance...")

    try:
        async with websockets.connect(
            URL,
            ping_interval=20,
            ping_timeout=None,
            open_timeout=15,
            max_queue=2048,
        ) as ws:
            print("WEBSOCKET CONNECTED")

            writer_task = asyncio.create_task(writer())
            reader_task = asyncio.create_task(receiver(ws))

            while time.monotonic() - start < DURATION:
                await asyncio.sleep(SAMPLE_INTERVAL)

                if reader_task.done() or writer_task.done():
                    break

                now = time.monotonic()
                elapsed = now - start

                usage = resource.getrusage(resource.RUSAGE_SELF)
                cpu_time = usage.ru_utime + usage.ru_stime
                wall_delta = now - last_sample_time
                cpu_delta = cpu_time - previous_cpu_time

                cpu_percent = (
                    cpu_delta / wall_delta * 100
                    if wall_delta > 0 else 0
                )

                memory = process_memory()

                metrics.writerow([
                    round(elapsed, 2),
                    round(cpu_percent, 2),
                    round(memory.get("VmRSS", 0), 2),
                    round(memory.get("VmHWM", 0), 2),
                    round(system_memory_available() or 0, 2),
                    queue.qsize(),
                    sum(counts.values()),
                    stats["bytes_written"],
                ])
                metrics_file.flush()

                print(
                    f"[{elapsed:.0f}s] "
                    f"events={sum(counts.values())} "
                    f"queue={queue.qsize()} "
                    f"written={stats['bytes_written'] / 1024**2:.2f} MiB "
                    f"RSS={memory.get('VmRSS', 0):.1f} MiB",
                    flush=True,
                )

            stop.set()

            if reader_task and not reader_task.done():
                try:
                    await reader_task
                except Exception as exc:
                    error = f"Receiver: {type(exc).__name__}: {exc}"

            elif reader_task:
                try:
                    await reader_task
                except Exception as exc:
                    error = f"Receiver: {type(exc).__name__}: {exc}"

            if writer_task and writer_task.done():
                try:
                    await writer_task
                except Exception as exc:
                    error = f"Writer: {type(exc).__name__}: {exc}"
            elif writer_task:
                await queue.put(None)
                try:
                    await writer_task
                except Exception as exc:
                    error = f"Writer: {type(exc).__name__}: {exc}"

    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"

    finally:
        stop.set()

        if reader_task and not reader_task.done():
            reader_task.cancel()
            await asyncio.gather(reader_task, return_exceptions=True)

        if writer_task and not writer_task.done():
            await queue.put(None)
            await asyncio.gather(writer_task, return_exceptions=True)

        metrics_file.close()

    actual_duration = time.monotonic() - start
    final_memory = process_memory()

    files = {
        p.name: p.stat().st_size
        for p in OUT_DIR.glob("*.jsonl")
    }

    total_bytes = sum(files.values())

    summary = {
        "started_at_utc": started_at,
        "ended_at_utc": utc_now(),
        "requested_duration_seconds": DURATION,
        "actual_duration_seconds": round(actual_duration, 2),
        "stream_counts": dict(counts),
        "total_events": sum(counts.values()),
        "events_per_second": round(
            sum(counts.values()) / actual_duration, 2
        ) if actual_duration else 0,
        "file_sizes_bytes": files,
        "total_bytes": total_bytes,
        "total_mib": round(total_bytes / 1024**2, 2),
        "average_write_mib_per_second": round(
            total_bytes / actual_duration / 1024**2, 4
        ) if actual_duration else 0,
        "queue_peak": stats["queue_peak"],
        "queue_capacity": QUEUE_LIMIT,
        "process_memory_final_mb": final_memory.get("VmRSS"),
        "process_memory_peak_mb": final_memory.get("VmHWM"),
        "all_streams_seen": all(counts[s] > 0 for s in STREAMS),
        "error": error,
    }

    summary_path.write_text(
        json.dumps(summary, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print("\n========== FINAL SUMMARY ==========")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print("\nResults directory:", OUT_DIR.resolve())


if __name__ == "__main__":
    asyncio.run(main())
