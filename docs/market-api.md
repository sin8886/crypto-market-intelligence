# Market read and replay API (Day 37-39)

The FastAPI service is read-only and serves persisted ClickHouse data. It does
not expose raw payloads from the quality audit table. Start ClickHouse first,
then run from the repository root in WSL:

```bash
uvicorn crypto_platform.api.main:app --app-dir src --host 0.0.0.0 --port 8000
```

Interactive OpenAPI is available at <http://localhost:8000/docs>; the raw
document is at `/openapi.json`. `CLICKHOUSE_HTTP_URL`, `CLICKHOUSE_USER`, and
`CLICKHOUSE_PASSWORD` configure the read connection. Defaults target the local
Compose ClickHouse service.

## Endpoints

| Method and path | Description | Result |
|---|---|---|
| `GET /healthz` | API process liveness; does not query ClickHouse | `200`, `{"status":"ok"}` |
| `GET /api/v1/overview` | ClickHouse connectivity, newest trade window/book snapshot timestamps, and audit row count | `200` overview object |
| `GET /api/v1/orderbook/{symbol}/latest` | Latest trusted book metrics for one symbol | `200` metric object or `404 BOOK_NOT_FOUND` |
| `GET /api/v1/metrics/trades` | Event-time or processing-time trade-window history | `200` page object |
| `GET /api/v1/quality` | Audit issue counts by code and latest occurrence | `200` quality summary |
| `GET /api/v1/replay/raw` | Time-bounded query over committed RAW archive segments, including Kafka offset gaps | `200` paged original records |

All returned times are UTC. Decimal metric values are serialized as JSON
strings to preserve precision. Historical windows use the half-open range
`[start_time, end_time)` and are ordered by `window_start`, then symbol and
window type. Queries use ClickHouse typed parameters rather than interpolating
user-provided values into SQL. `FINAL` reads the current replacement row for
each logical metric key.

### Historical metric parameters

`start_time` and `end_time` are required ISO-8601 timestamps with a timezone;
`start_time` must be earlier than `end_time`. Optional `symbol` is 5–20
alphanumeric characters and `window_type` is `event_time` or
`processing_time`. `limit` defaults to 50 and is bounded from 1 to 200;
`offset` defaults to 0 and must be nonnegative. The response contains `has_more`
and `next_offset` when another page exists.

Example:

```bash
curl -G 'http://localhost:8000/api/v1/metrics/trades' \
  --data-urlencode 'start_time=2026-12-20T00:00:00Z' \
  --data-urlencode 'end_time=2026-12-21T00:00:00Z' \
  --data-urlencode 'symbol=BTCUSDT' \
  --data-urlencode 'window_type=event_time' \
  --data-urlencode 'limit=50' --data-urlencode 'offset=0'
```

## Error response contract

Errors use `{"code":"...","message":"..."}`; validation errors also
include a `details` array. Stable codes are `VALIDATION_ERROR` (422),
`INVALID_SYMBOL`, `TIMEZONE_REQUIRED`, and `INVALID_TIME_RANGE` (400),
`BOOK_NOT_FOUND` (404), `CLICKHOUSE_QUERY_FAILED` (502), and
`CLICKHOUSE_UNAVAILABLE` (503). Database and network error details are kept
generic so credentials and SQL internals are not returned to API clients.

## Local checks

```bash
PYTHONPATH=src pytest tests/test_market_api.py
ruff check src/crypto_platform/api tests/test_market_api.py
```

## WebSocket market stream

Connect to `ws://localhost:8000/ws/market`. The server sends a `connected` event, then accepts one subscription per JSON message:

```json
{"action":"subscribe","channel":"trades","symbol":"BTCUSDT"}
```

Supported channels are `trades` (from `market.trade.aggregate`) and `book` (trusted snapshots from `market.metrics`). Use `action: "unsubscribe"` with the same channel and symbol to stop that subscription. Data messages have `type`, `symbol`, and `data` fields. Invalid subscription requests return an `error` message with code `INVALID_SUBSCRIPTION`.

The server sends a `heartbeat` message every 20 seconds. Reply with `{"action":"pong","id":"<heartbeat id>"}`; connections that do not reply within 10 seconds are closed. Each client has its own bounded outbound queue. If a client cannot keep up, only that connection is closed with WebSocket code 1013.

The bridge reads `market.trade.aggregate` and `market.metrics` from Kafka. Set `KAFKA_BOOTSTRAP_SERVERS` to override the default `localhost:9092`.

## RAW history and replay

The RAW query and replay read committed, checksummed `*.jsonl.gz` segments and their `manifest.jsonl` entries under `RAW_ARCHIVE_ROOT` (default `data/raw/archive`). Uncommitted segment files are ignored. `raw_payload` is returned as archived and is not parsed and re-serialized. Queries require timezone-aware `start_time` and `end_time`, use the half-open receive-time range `[start_time, end_time)`, support optional `symbol` and `event_type`, and are capped at seven days and 1,000 HTTP rows per page.

The API can only replay data that has been captured. Run the RAW Kafka archive consumer in a separate WSL terminal before expecting live archive files:

```bash
PYTHONPATH=src python scripts/ingest/kafka_raw_archive_consumer.py
```

The consumer writes compressed segments under `data/raw/archive` by default. Override the path with `RAW_ARCHIVE_ROOT`. It also produces the existing local DWD files under `data/processed/dwd`.

Kafka offset discontinuities are returned in `gaps_before` on the following archived record and emitted as separate `type: "gap"` WebSocket messages before that event. A gap names the source topic, partition, missing offset range, and following offset. The service marks observed internal offset jumps; it cannot claim completeness before the first or after the last captured offset.

Connect to `ws://localhost:8000/ws/replay` and send a start request:

```json
{"action":"start","start_time":"2026-12-20T00:00:00Z","end_time":"2026-12-20T01:00:00Z","symbol":"BTCUSDT","speed":1}
```

Playback starts immediately and streams `raw_event` records in receive-time order. The optional speed is bounded from `0.1` to `100`. Send `{"action":"pause"}`, `{"action":"resume"}`, `{"action":"set_speed","speed":2}`, `{"action":"seek","received_at":"2026-12-20T00:30:00Z"}`, or `{"action":"stop"}` to control playback. A replay is limited to 5,000 events per WebSocket session; the `replay_started.truncated` field reports when more matching events exist.
