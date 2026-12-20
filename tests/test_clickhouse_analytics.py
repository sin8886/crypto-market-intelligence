from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace

import httpx
import pytest

from crypto_platform.clients.clickhouse_analytics_consumer import ClickHouseAnalyticsConsumer
from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter
from crypto_platform.storage.clickhouse_dwd import KafkaSourcePosition

TRADE = {
    "window_type": "event_time",
    "symbol": "BTCUSDT",
    "window_start": "2026-12-20T00:00:00Z",
    "window_end": "2026-12-20T00:00:10Z",
    "trade_count": 2,
    "base_quantity": "0.12345678901234567890123456789012345678",
    "quote_volume": "12.345678901234567890123456789012345678",
    "buy_aggressor_quantity": "0.1",
    "sell_aggressor_quantity": "0.02345678901234567890123456789012345678",
    "delta_quantity": "0.07654321098765432109876543210987654322",
    "cvd": "-0.00000000000000000000000000000000000001",
    "received_at": "2026-12-20T00:00:11Z",
}
SOURCE = KafkaSourcePosition("market.trade.aggregate", 1, 17)


def test_batch_write_replicates_exact_decimal_to_dws_and_ads():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, text="")

    with ClickHouseAnalyticsWriter(transport=httpx.MockTransport(handler)) as writer:
        assert writer.insert_trade_aggregates([(TRADE, SOURCE)]) == 1

    assert len(requests) == 2
    assert "market_dws.trade_window_metrics" in requests[0].url.params["query"]
    assert "market_ads.trade_window_overview" in requests[1].url.params["query"]
    row = json.loads(requests[0].content)
    assert row["base_quantity"] == TRADE["base_quantity"]
    assert row["cvd"] == TRADE["cvd"]
    assert row["window_revision"] == 1
    assert (row["source_topic"], row["source_partition"], row["source_offset"]) == (
        SOURCE.topic,
        SOURCE.partition,
        SOURCE.offset,
    )


def test_transient_clickhouse_error_retries_with_backoff():
    requests = []
    sleeps = []

    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(503, text="temporary outage")
        return httpx.Response(200)

    with ClickHouseAnalyticsWriter(
        transport=httpx.MockTransport(handler),
        retry_sleep=sleeps.append,
    ) as writer:
        writer.write_trade_aggregate({**TRADE, "window_revision": 2}, SOURCE)

    assert len(requests) == 3  # DWS retry, then ADS
    assert sleeps == [0.25]
    assert json.loads(requests[1].content)["window_revision"] == 2


def test_nontransient_clickhouse_error_is_not_retried():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(400, text="bad insert")

    with ClickHouseAnalyticsWriter(
        transport=httpx.MockTransport(handler), retry_sleep=lambda _: None
    ) as writer:
        with pytest.raises(httpx.HTTPStatusError):
            writer.write_trade_aggregate(TRADE, SOURCE)
    assert len(requests) == 1


def test_book_metric_stream_write_targets_dws_and_ads():
    requests = []
    event = {
        "metric_type": "trusted_book_snapshot",
        "symbol": "BTCUSDT",
        "book_version": 3,
        "update_id": 101,
        "generated_at": "2026-12-20T00:00:00Z",
        "received_at": "2026-12-20T00:00:01Z",
        "best_bid_price": "100.00",
        "best_bid_quantity": "2.00",
        "best_ask_price": "101.00",
        "best_ask_quantity": "1.00",
        "spread": "1.00",
        "mid_price": "100.50",
        "bid_depth": "5.00",
        "ask_depth": "5.00",
        "depth_imbalance": "0",
        "microprice": "100.6666666666666666666666666666667",
    }

    def handler(request):
        requests.append(request)
        return httpx.Response(200)

    with ClickHouseAnalyticsWriter(transport=httpx.MockTransport(handler)) as writer:
        assert writer.write_book_metrics(
            event, KafkaSourcePosition("market.metrics", 0, 9)
        ) == 1
    assert len(requests) == 2
    assert "market_dws.book_metrics" in requests[0].url.params["query"]
    assert "market_ads.latest_book_metrics" in requests[1].url.params["query"]
    assert json.loads(requests[0].content)["microprice"] == event["microprice"]


def test_invalid_metric_does_not_write_anything():
    calls = []
    event = {**TRADE, "base_quantity": "NaN"}
    writer = ClickHouseAnalyticsWriter(
        transport=httpx.MockTransport(lambda request: calls.append(request) or httpx.Response(200))
    )
    try:
        with pytest.raises(ValueError, match="finite"):
            writer.write_trade_aggregate(event, SOURCE)
        assert calls == []
    finally:
        writer.close()


def test_legacy_flink_aggregate_without_cvd_fields_is_compatible():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200)

    legacy = {
        key: value
        for key, value in TRADE.items()
        if key not in {"delta_quantity", "cvd"}
    }
    with ClickHouseAnalyticsWriter(transport=httpx.MockTransport(handler)) as writer:
        writer.write_trade_aggregate(legacy, SOURCE)
    row = json.loads(requests[0].content)
    assert row["delta_quantity"] == "0.07654321098765432109876543210987654322"
    assert row["cvd"] == row["delta_quantity"]


def test_reconciliation_compares_deduplicated_counts_and_sums():
    body = (
        '{"layer":"dws","rows":2,"trades":9,"base_quantity":'
        '0.12345678901234567890123456789012345678,"quote_volume":120.1}\n'
        '{"layer":"ads","rows":2,"trades":9,"base_quantity":'
        '0.12345678901234567890123456789012345678,"quote_volume":120.1}\n'
    )
    with ClickHouseAnalyticsWriter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, text=body))
    ) as writer:
        result = writer.reconcile_trade_windows()
    assert result["matches"] is True
    assert result["dws"]["trades"] == result["ads"]["trades"] == 9
    assert result["dws"]["base_quantity"] == Decimal(
        "0.12345678901234567890123456789012345678"
    )


class _FakeWriter:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []
        self.audit = []

    def write_trade_aggregate(self, event, source):
        self.calls.append((event, source))
        if self.fail:
            raise RuntimeError("ClickHouse unavailable")

    def close(self):
        pass

    def record_quality_issue(self, source, **kwargs):
        self.audit.append((source, kwargs))


class _FakeConsumer:
    def __init__(self, **kwargs):
        self.commits = []

    async def commit(self, offsets):
        self.commits.append(offsets)


def _consumer(writer):
    instance = None

    def factory(*topics, **kwargs):
        nonlocal instance
        instance = _FakeConsumer(**kwargs)
        return instance

    service = ClickHouseAnalyticsConsumer(writer=writer, consumer_factory=factory)
    return service, instance


def test_stream_consumer_commits_offset_after_successful_sink_write():
    writer = _FakeWriter()
    service, consumer = _consumer(writer)
    message = SimpleNamespace(
        topic="market.trade.aggregate",
        partition=1,
        offset=17,
        value=json.dumps(TRADE).encode(),
    )
    asyncio.run(service.process_message(message))
    assert len(consumer.commits) == 1
    assert list(consumer.commits[0].values()) == [18]


def test_stream_consumer_does_not_commit_when_sink_fails():
    writer = _FakeWriter(fail=True)
    service, consumer = _consumer(writer)
    message = SimpleNamespace(
        topic="market.trade.aggregate",
        partition=1,
        offset=17,
        value=json.dumps(TRADE).encode(),
    )
    with pytest.raises(RuntimeError, match="ClickHouse unavailable"):
        asyncio.run(service.process_message(message))
    assert consumer.commits == []


def test_stream_consumer_parses_unquoted_decimal_json_without_float_loss():
    writer = _FakeWriter()
    service, _ = _consumer(writer)
    payload = (
        '{"window_type":"event_time","symbol":"BTCUSDT",'
        '"window_start":"2026-12-20T00:00:00Z",'
        '"window_end":"2026-12-20T00:00:10Z","trade_count":1,'
        '"base_quantity":0.12345678901234567890123456789012345678,'
        '"quote_volume":12.34,"buy_aggressor_quantity":0.1,'
        '"sell_aggressor_quantity":0.02345678901234567890123456789012345678,'
        '"delta_quantity":0.07654321098765432109876543210987654322,'
        '"cvd":-0.00000000000000000000000000000000000001}'
    )
    message = SimpleNamespace(
        topic="market.trade.aggregate",
        partition=1,
        offset=18,
        value=payload.encode(),
    )
    asyncio.run(service.process_message(message))
    assert writer.calls[0][0]["base_quantity"] == Decimal(
        "0.12345678901234567890123456789012345678"
    )


def test_stream_consumer_audits_invalid_json_then_commits_offset():
    writer = _FakeWriter()
    service, consumer = _consumer(writer)
    message = SimpleNamespace(
        topic="market.trade.aggregate", partition=2, offset=8, value=b"not-json"
    )
    asyncio.run(service.process_message(message))
    assert writer.audit[0][1]["issue_code"] == "INVALID_JSON"
    assert writer.audit[0][1]["raw_payload"] == "not-json"
    assert list(consumer.commits[0].values()) == [9]


def test_stream_consumer_audit_failure_does_not_commit_offset():
    class BrokenAuditWriter(_FakeWriter):
        def record_quality_issue(self, source, **kwargs):
            raise RuntimeError("audit table unavailable")

    service, consumer = _consumer(BrokenAuditWriter())
    message = SimpleNamespace(
        topic="market.trade.aggregate", partition=0, offset=4, value=b"not-json"
    )
    with pytest.raises(RuntimeError, match="audit table unavailable"):
        asyncio.run(service.process_message(message))
    assert consumer.commits == []
