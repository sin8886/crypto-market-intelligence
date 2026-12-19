import hashlib
import json

import polars as pl

from crypto_platform.processing.raw_to_dwd import process_raw_file


def test_processes_raw_idempotently_marks_duplicates_and_quarantines(tmp_path):
    source = tmp_path / "raw.jsonl"
    output = tmp_path / "dwd"
    raw_rows = [
        {
            "symbol": "BTCUSDT",
            "event_type": "trade",
            "received_at": "2026-12-19T12:00:00Z",
            "raw_payload": json.dumps(
                {
                    "e": "trade", "s": "BTCUSDT", "t": 5,
                    "p": "1.2300", "q": "0.0100", "T": 10,
                    "E": 11, "m": False,
                }
            ),
        },
        {
            "symbol": "BTCUSDT",
            "event_type": "trade",
            "received_at": "2026-12-19T12:00:01Z",
            "raw_payload": json.dumps(
                {
                    "e": "trade", "s": "BTCUSDT", "t": 5,
                    "p": "1.2300", "q": "0.0100", "T": 10,
                    "E": 11, "m": False,
                }
            ),
        },
        {"symbol": "BTCUSDT", "event_type": "trade", "received_at": "bad", "raw_payload": "{"},
    ]
    source.write_text("".join(json.dumps(row) + "\n" for row in raw_rows))
    original_hash = hashlib.sha256(source.read_bytes()).hexdigest()

    first = process_raw_file(source, output)
    dwd_path = output / first["dwd_files"][0]["file"]
    rows = pl.read_parquet(dwd_path).to_dicts()
    quarantine = (output / first["quarantine_file"]).read_text().splitlines()
    second = process_raw_file(source, output)

    assert [row["is_duplicate"] for row in rows] == [False, True]
    assert rows[0]["price"] == "1.2300"
    assert first["quarantined_rows"] == 1
    assert first["row_count_reconciled"] is True
    assert first["reason_code_counts"] == {"INVALID_RAW_JSON": 1}
    assert len(quarantine) == 1
    assert (output / "raw.quality.csv").exists()
    assert second == first
    assert first["dwd_row_count_reconciled"] is True
    assert len((output / "manifest.jsonl").read_text().splitlines()) == 1
    assert hashlib.sha256(source.read_bytes()).hexdigest() == original_hash


def test_reads_gzip_jsonl(tmp_path):
    import gzip

    source = tmp_path / "raw.jsonl.gz"
    raw = {
        "symbol": "BTCUSDT",
        "event_type": "trade",
        "received_at": "2026-12-19T12:00:00Z",
        "raw_payload": json.dumps(
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "10", "q": "2", "T": 3, "E": 4, "m": True}
        ),
    }
    with gzip.open(source, "wt", encoding="utf-8") as output:
        output.write(json.dumps(raw) + "\n")

    report = process_raw_file(source, tmp_path / "out")
    assert report["normalized_rows"] == 1
