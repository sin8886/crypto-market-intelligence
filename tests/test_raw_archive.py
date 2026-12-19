import gzip
import hashlib
import json

import pytest

from crypto_platform.storage.raw_archive import RawArchiveWriter


def record(index, *, symbol="BTCUSDT", received_at="2026-12-19T12:00:00Z"):
    return {
        "symbol": symbol,
        "event_type": "trade",
        "received_at": received_at,
        "raw_payload": json.dumps({"id": index}),
    }


def test_rolls_compressed_segments_and_manifest_by_record_limit(tmp_path):
    writer = RawArchiveWriter(tmp_path, max_records=2)
    writer.write(record(1))
    assert not list(tmp_path.rglob("*.jsonl.gz"))
    writer.write(record(2))
    writer.write(record(3))
    writer.close()

    files = sorted(tmp_path.rglob("*.jsonl.gz"))
    assert len(files) == 2
    segment_counts = sorted(
        len(gzip.decompress(path.read_bytes()).splitlines()) for path in files
    )
    assert segment_counts == [1, 2]
    manifest = files[0].parent / "manifest.jsonl"
    entries = [json.loads(line) for line in manifest.read_text().splitlines()]
    for entry in entries:
        archive = files[0].parent / entry["file"]
        assert hashlib.sha256(archive.read_bytes()).hexdigest() == entry["sha256"]


def test_partitions_by_date_symbol_and_event_type(tmp_path):
    writer = RawArchiveWriter(tmp_path)
    writer.write(record(1))
    writer.write(record(2, symbol="ETHUSDT"))
    writer.write(record(3, received_at="2026-12-20T00:00:00Z"))
    writer.close()

    assert len(list(tmp_path.rglob("manifest.jsonl"))) == 3


def test_rejects_bad_partition_fields_and_naive_timestamps(tmp_path):
    writer = RawArchiveWriter(tmp_path)
    with pytest.raises(ValueError, match="ISO-8601"):
        writer.write({"symbol": "BTCUSDT", "event_type": "trade"})
    with pytest.raises(ValueError, match="timezone"):
        writer.write(record(1, received_at="2026-12-19T12:00:00"))
