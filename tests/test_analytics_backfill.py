import json

from crypto_platform.processing.analytics_backfill import backfill_analytics_jsonl


class FakeWriter:
    def __init__(self):
        self.trades = []
        self.audit = []
        self.runs = []

    def record_backfill_run(self, **row):
        self.runs.append(row)

    def record_quality_issue(self, source, **row):
        self.audit.append((source, row))

    def insert_trade_aggregates(self, records):
        self.trades.extend(records)
        return len(records)

    def insert_book_metrics(self, records):
        return len(records)


def test_jsonl_backfill_writes_valid_rows_audits_invalid_and_tracks_run(tmp_path):
    path = tmp_path / "analytics.jsonl"
    event = {
        "window_type": "event_time",
        "window_revision": 2,
        "symbol": "BTCUSDT",
        "window_start": "2026-12-20T00:00:00Z",
        "window_end": "2026-12-20T00:00:10Z",
        "trade_count": 1,
        "base_quantity": "0.01",
        "quote_volume": "1.00",
        "buy_aggressor_quantity": "0.01",
        "sell_aggressor_quantity": "0",
        "received_at": "2026-12-20T00:00:11Z",
    }
    path.write_text(
        json.dumps(
            {
                "topic": "market.trade.aggregate",
                "partition": 0,
                "offset": 42,
                "value": event,
            }
        )
        + "\nnot-json\n",
        encoding="utf-8",
    )
    writer = FakeWriter()

    result = backfill_analytics_jsonl(path, writer)

    assert result["status"] == "COMPLETED"
    assert (result["records_read"], result["records_written"], result["records_rejected"]) == (
        2,
        1,
        1,
    )
    assert writer.trades[0][0]["window_revision"] == 2
    assert writer.trades[0][1].offset == 42
    assert writer.audit[0][1]["issue_code"] == "INVALID_BACKFILL_RECORD"
    assert [row["status"] for row in writer.runs] == ["RUNNING", "COMPLETED"]


def test_backfill_marks_run_failed_when_sink_is_unavailable(tmp_path):
    path = tmp_path / "analytics.jsonl"
    path.write_text(
        json.dumps(
            {
                "topic": "market.trade.aggregate",
                "partition": 0,
                "offset": 1,
                "value": {},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    class OfflineWriter(FakeWriter):
        def insert_trade_aggregates(self, records):
            raise OSError("ClickHouse unavailable")

    writer = OfflineWriter()
    try:
        backfill_analytics_jsonl(path, writer)
    except OSError as error:
        assert str(error) == "ClickHouse unavailable"
    else:
        raise AssertionError("expected sink failure")

    assert [row["status"] for row in writer.runs] == ["RUNNING", "FAILED"]
