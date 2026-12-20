from datetime import UTC, datetime

from fastapi.testclient import TestClient

from crypto_platform.api.main import create_app
from crypto_platform.api.replay import RawArchiveReader
from crypto_platform.storage.raw_archive import RawArchiveWriter


def _record(offset, received_at, *, symbol="BTCUSDT", event_type="trade"):
    return {
        "exchange": "binance",
        "market_type": "spot",
        "symbol": symbol,
        "event_type": event_type,
        "received_at": received_at,
        "raw_payload": '{"e":"trade","s":"BTCUSDT","t":1}',
        "kafka_topic": "market.trade.raw",
        "kafka_partition": 0,
        "kafka_offset": offset,
    }


def _archive(tmp_path):
    writer = RawArchiveWriter(tmp_path, max_records=2)
    writer.write(_record(10, "2026-12-20T05:00:00Z"))
    writer.write(_record(12, "2026-12-20T05:00:02Z"))
    writer.write(_record(13, "2026-12-20T05:00:03Z", symbol="ETHUSDT"))
    writer.close()
    return RawArchiveReader(tmp_path)


class NoopBridge:
    async def start(self):
        pass

    async def stop(self):
        pass


def test_raw_replay_query_returns_original_payload_and_marks_offset_gap(tmp_path):
    reader = _archive(tmp_path)

    result = reader.query(
        start_time=datetime(2026, 12, 20, 5, 0, tzinfo=UTC),
        end_time=datetime(2026, 12, 20, 5, 1, tzinfo=UTC),
        symbol="BTCUSDT",
        limit=1,
    )

    assert result["total"] == 2
    assert result["has_more"] is True
    assert (
        result["events"][0]["record"]["raw_payload"]
        == _record(10, "2026-12-20T05:00:00Z")["raw_payload"]
    )
    assert result["events"][1:2] == []
    second_page = reader.query(
        start_time=datetime(2026, 12, 20, 5, 0, tzinfo=UTC),
        end_time=datetime(2026, 12, 20, 5, 1, tzinfo=UTC),
        symbol="BTCUSDT",
        limit=1,
        offset=1,
    )
    assert second_page["total_gaps"] == 1
    assert second_page["events"][0]["gaps_before"][0]["missing_from_offset"] == 11
    assert second_page["events"][0]["gaps_before"][0]["missing_to_offset"] == 11


def test_replay_http_endpoint_filters_and_paginates(tmp_path):
    app = create_app(replay_reader=_archive(tmp_path), kafka_bridge=NoopBridge())
    client = TestClient(app)

    response = client.get(
        "/api/v1/replay/raw",
        params={
            "start_time": "2026-12-20T05:00:00Z",
            "end_time": "2026-12-20T05:01:00Z",
            "symbol": "BTCUSDT",
            "limit": 1,
        },
    )

    assert response.status_code == 200
    assert response.json()["total"] == 2
    assert response.json()["has_more"] is True
    assert response.json()["events"][0]["record"]["kafka_offset"] == 10


def test_replay_http_endpoint_requires_valid_time_range(tmp_path):
    app = create_app(replay_reader=_archive(tmp_path), kafka_bridge=NoopBridge())
    client = TestClient(app)

    response = client.get(
        "/api/v1/replay/raw",
        params={
            "start_time": "2026-12-21T05:00:00Z",
            "end_time": "2026-12-20T05:00:00Z",
        },
    )

    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_REPLAY_RANGE"


def test_raw_replay_deduplicates_redelivered_kafka_offsets(tmp_path):
    writer = RawArchiveWriter(tmp_path, max_records=1)
    writer.write(_record(10, "2026-12-20T05:00:00Z"))
    writer.write(_record(10, "2026-12-20T05:00:01Z"))
    writer.close()

    result = RawArchiveReader(tmp_path).query(
        start_time=datetime(2026, 12, 20, 5, 0, tzinfo=UTC),
        end_time=datetime(2026, 12, 20, 5, 1, tzinfo=UTC),
        symbol="BTCUSDT",
    )

    assert result["total"] == 1
    assert result["total_gaps"] == 0
    assert result["events"][0]["record"]["kafka_offset"] == 10


def test_replay_websocket_emits_gap_then_real_raw_event(tmp_path):
    app = create_app(replay_reader=_archive(tmp_path), kafka_bridge=NoopBridge())
    client = TestClient(app)

    with client.websocket_connect("/ws/replay") as websocket:
        websocket.send_json(
            {
                "action": "start",
                "start_time": "2026-12-20T05:00:00Z",
                "end_time": "2026-12-20T05:01:00Z",
                "symbol": "BTCUSDT",
                "speed": 100,
            }
        )
        started = websocket.receive_json()
        first_event = websocket.receive_json()
        gap = websocket.receive_json()
        second_event = websocket.receive_json()
        complete = websocket.receive_json()

    assert started["type"] == "replay_started"
    assert started["event_count"] == 2
    assert first_event["type"] == "raw_event"
    assert first_event["record"]["kafka_offset"] == 10
    assert gap == {
        "type": "gap",
        "source_topic": "market.trade.raw",
        "source_partition": 0,
        "missing_from_offset": 11,
        "missing_to_offset": 11,
        "before_offset": 12,
    }
    assert second_event["type"] == "raw_event"
    assert (
        second_event["record"]["raw_payload"] == _record(12, "2026-12-20T05:00:02Z")["raw_payload"]
    )
    assert complete["type"] == "replay_complete"


def test_replay_websocket_supports_pause_resume_speed_and_stop(tmp_path):
    writer = RawArchiveWriter(tmp_path, max_records=10)
    writer.write(_record(10, "2026-12-20T05:00:00Z"))
    writer.write(_record(11, "2026-12-20T05:00:20Z"))
    writer.close()
    app = create_app(replay_reader=RawArchiveReader(tmp_path), kafka_bridge=NoopBridge())
    client = TestClient(app)

    with client.websocket_connect("/ws/replay") as websocket:
        websocket.send_json(
            {
                "action": "start",
                "start_time": "2026-12-20T05:00:00Z",
                "end_time": "2026-12-20T05:01:00Z",
                "symbol": "BTCUSDT",
                "speed": 0.1,
            }
        )
        assert websocket.receive_json()["type"] == "replay_started"
        assert websocket.receive_json()["type"] == "raw_event"
        websocket.send_json({"action": "pause"})
        assert websocket.receive_json() == {"type": "control_ack", "action": "pause"}
        websocket.send_json({"action": "resume"})
        assert websocket.receive_json() == {"type": "control_ack", "action": "resume"}
        websocket.send_json({"action": "set_speed", "speed": 100})
        assert websocket.receive_json() == {
            "type": "control_ack",
            "action": "set_speed",
            "speed": 100.0,
        }
        websocket.send_json({"action": "stop"})
        assert websocket.receive_json() == {"type": "control_ack", "action": "stop"}
        assert websocket.receive_json()["type"] == "replay_stopped"
