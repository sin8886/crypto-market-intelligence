import json
from datetime import UTC, datetime

from crypto_platform.clients.rest_client import DepthSnapshot
from crypto_platform.processing.orderbook_replay import replay_depth_events, restore_state


def depth_event(event_id, event_time=1000, bids=None, asks=None):
    return {
        "e": "depthUpdate", "E": event_time, "s": "BTCUSDT",
        "U": event_id, "u": event_id,
        "b": bids or [], "a": asks or [],
    }


def test_replay_time_range_and_online_snapshot_parity(tmp_path):
    source = tmp_path / "raw.jsonl"
    records = [
        {"symbol": "BTCUSDT", "raw_payload": json.dumps(depth_event(101, 1000))},
        {
            "symbol": "BTCUSDT",
            "raw_payload": json.dumps(
                depth_event(102, 2000, bids=[["100", "3"]])
            ),
        },
    ]
    source.write_text("".join(json.dumps(row) + "\n" for row in records))
    initial = DepthSnapshot("BTCUSDT", 100, (("100", "1"),), (("101", "2"),))
    online = DepthSnapshot("BTCUSDT", 102, (("100", "3"),), (("101", "2"),))

    result = replay_depth_events(
        source,
        symbol="BTCUSDT",
        initial_snapshot=initial,
        start_time=datetime.fromtimestamp(1.5, UTC),
        end_time=datetime.fromtimestamp(2.5, UTC),
        online_snapshot=online,
    )

    assert result["last_update_id"] == 102
    assert result["applied_events"] == 1
    assert result["warmup_events"] == 1
    assert result["ignored_events"] == 0
    assert result["online_snapshot_parity"]["matches"] is True


def test_replay_continues_from_published_state_snapshot(tmp_path):
    source = tmp_path / "empty.jsonl"
    source.write_text("")
    state = {
        "symbol": "BTCUSDT", "update_id": 120, "version": 8,
        "bids": [["100", "2"]], "asks": [["101", "3"]],
    }
    result = replay_depth_events(source, symbol="BTCUSDT", state_snapshot=state)
    assert result["last_update_id"] == 120
    assert result["state"] == "synchronized"


def test_restore_state_preserves_levels_and_update_id():
    book = restore_state(
        {"symbol": "BTCUSDT", "update_id": 8, "bids": [["1", "2"]], "asks": [["3", "4"]]}
    )
    assert book.last_update_id == 8
    assert book.best_bid[0].as_tuple().digits == (1,)
