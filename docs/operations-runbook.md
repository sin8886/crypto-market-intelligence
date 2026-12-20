# Operations runbook (Days 43–49)

This runbook is for the WSL Ubuntu project directory. Commands produce local
artifacts and measurements; keep the timestamped output with the run notes if
you need a reviewable report. Do not treat an empty table as a successful
reconciliation.

## Day 43: end-to-end data path

| Component | Input | Work | Output |
|---|---|---|---|
| `market-collector` | Binance combined Spot WS | reconnects and publishes depth, trade, bookTicker, and kline events | `market.*.raw` |
| Flink `market-schema-validation` | depth and trade RAW topics | validates event shape, emits accepted and quarantine records, computes windows | `market.events.valid`, `market.quarantine.raw`, `market.trade.aggregate` |
| `orderbook-state-publisher` | Binance REST snapshot + depth WS | bridges snapshot/update IDs and publishes versioned trusted book state | `market.book.state` |
| `kafka-archive-consumer` | raw Kafka topics | persists checksummed compressed segments and normalized partitioned Parquet | `data/raw/archive`, `data/processed/dwd` volumes |
| `clickhouse-dwd-consumer` | trade/depth RAW topics | validates typed DWD events and writes source Kafka coordinates | `market_dwd` |
| `clickhouse-analytics-consumer` | Flink aggregate and book metric topics | writes DWS/ADS and quality audit rows before committing offsets | `market_dws`, `market_ads`, `market_ops` |
| `market-api` | ClickHouse and RAW archive volume | serves read-only REST, archive replay, and Kafka-backed WebSocket | port 8000 |
| `frontend` | Market API | displays overview, order book, and historical windows | port 5173 |

Start dependencies, topics, pipeline services, and Flink:

```bash
docker compose up -d kafka clickhouse
docker compose run --rm kafka-topics
docker compose --profile pipeline --profile flink up -d --build
mvn -f flink-job/pom.xml -Dmaven.repo.local=/tmp/crypto-m2 -DskipTests clean package
docker cp flink-job/target/market-validation-job-1.0.0.jar "$(docker compose ps -q flink-jobmanager):/tmp/market-validation-job.jar"
docker compose exec flink-jobmanager /opt/flink/bin/flink run -d -m flink-jobmanager:8081 /tmp/market-validation-job.jar --brokers kafka:29092
```

Check service state and API:

```bash
docker compose --profile pipeline --profile flink ps
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
curl -fsS http://localhost:8000/healthz
curl -fsS http://localhost:8000/api/v1/overview
```

Let the services run long enough to collect data, then run the cross-layer
reconciliation below. Check Kafka consumer lag if any layer has no rows.

## Day 44: quality and layer reconciliation

Run the reconciliation in the API container so it can see the shared archive
volume. It verifies manifest checksums and counts, compares recent archived
trade business keys and Kafka coordinates with ClickHouse DWD, and compares
DWS with ADS totals. A nonzero exit code means a mismatch or archive-integrity
issue needs investigation.

```bash
docker compose exec market-api python scripts/validation/pipeline_reconciliation.py
```

Inspect one exact DWD record by Kafka coordinates or business key:

```bash
docker compose exec clickhouse clickhouse-client --user "${CLICKHOUSE_USER:-crypto}" --password "${CLICKHOUSE_PASSWORD:-crypto-local}" --query "SELECT symbol, trade_id, trade_time, source_topic, source_partition, source_offset FROM market_dwd.trade_events FINAL ORDER BY received_at DESC LIMIT 20"
```

The report maps missing RAW-to-DWD trades back to source topic, partition,
offset, and archive segment. It also reports DWD-only keys and matching
business keys whose source coordinates differ. DWS/ADS aggregate comparisons cover retained table history; the
RAW-to-DWD comparison is bounded to the most recent 24 hours.

The archive consumer commits nonempty archive batches at the configured
`RAW_ARCHIVE_FLUSH_INTERVAL_SECONDS` (default 5 seconds), even before the
500-record batch limit. The first reconciliation may return
`archive_coverage_ready: false` while the first segment is being committed;
wait for a segment and run it again. Historical DWD rows outside the source
offsets represented by the current RAW archive are listed as
`outside_archive_coverage`, not reported as missing RAW records.

## Day 45: controlled fault and recovery observations

Capture the pre-fault consumer offsets and service state:

```bash
docker compose --profile pipeline --profile flink ps
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe
```

Perform one fault at a time and record UTC start/end, affected service, observed
lag, restart time, missing offsets, and whether replay/backfill was needed.

```bash
# Collector disconnect/reconnect
docker compose stop market-collector
docker compose start market-collector

# Kafka broker restart
docker compose restart kafka

# Flink TaskManager restart; confirm the job recovers from its checkpoint
docker compose restart flink-taskmanager
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081

# ClickHouse pause/resume; consumers should retry and catch up
docker compose pause clickhouse
docker compose unpause clickhouse
docker compose --profile pipeline logs --since=10m clickhouse-dwd-consumer clickhouse-analytics-consumer
```

Check consumer-group lag again and rerun Day44 reconciliation after recovery.
If a component has advanced Kafka offsets without corresponding durable writes,
record that as a defect and use the documented backfill path; do not infer
zero-loss from a healthy container alone.

## Day 46: online, replay, and offline parity (deferred)

The deterministic RAW replay and book replay tests remain useful, but they do
not prove exact parity with the current online book publisher. The publisher
and the market collector open independent Binance depth WebSocket connections,
so their update ID sequences can differ. Exact live-versus-replay parity is
deferred; it is not required for normal collection, book publication, API, or
dashboard operation. Do not report the parity acceptance as passed.

To complete this acceptance later, first make online snapshot publication and
RAW archival use the same Kafka depth sequence, buffering events while the REST
snapshot is fetched. Then replay a bounded interval from those archived events
and compare final update ID, bids, asks, and top-N depth with the online
snapshot. The existing deterministic checks can still be run independently:

```bash
PYTHONPATH=src pytest tests/test_orderbook_replay.py tests/test_market_replay.py
curl -G 'http://localhost:8000/api/v1/replay/raw' --data-urlencode 'start_time=2026-12-20T00:00:00Z' --data-urlencode 'end_time=2026-12-21T00:00:00Z' --data-urlencode 'symbol=BTCUSDT' --data-urlencode 'limit=1000' --data-urlencode 'offset=0'
```

For offline correction/backfill, replay a prepared JSONL file twice with
`scripts/ingest/clickhouse_analytics_backfill.py` and check the `FINAL` DWS/ADS
rows. Record any online/offline difference with the event range and source
offset; exact decimal strings should be compared without float conversion.

## Day 47: reproducible benchmark capture

The ClickHouse analytics benchmark seeds 100,800 rows into each temporary
layout, executes the same last-hour query five times per layout, checks result
parity, and reports median/P50/P95 wall and server latency, rows/bytes read,
seed rate, and table disk bytes. It drops its temporary benchmark tables on
exit.

```bash
PYTHONPATH=src python scripts/validation/clickhouse_analytics_benchmark.py
```

Capture ingest throughput, queue peak, CPU, RSS, and written bytes from the
existing collector benchmark. Set a duration appropriate for your machine;
save the printed run directory and `summary.json` with the report.

```bash
CAPTURE_DURATION_SECONDS=300 PYTHONPATH=src python scripts/validation/storage_test.py
docker stats --no-stream
```

Record CPU model, RAM, Docker/WSL limits, dataset size, duration, and date next
to the output. Report observed values and do not generalize them into a target
without a defined workload and machine.

## Day 48: Compose profiles and resource controls

| Profile | Services |
|---|---|
| no profile | Kafka, ClickHouse, one-shot topic creator when explicitly run |
| `pipeline` | collector, order-book publisher, RAW archive, DWD, analytics, API |
| `flink` | Flink JobManager and TaskManager |
| `collector`, `orderbook`, `archive`, `dwd`, `analytics`, `api` | the named service only |
| `examples` | Flink services and the optional WordCount submit job |

```bash
docker compose config -q
docker compose --profile pipeline --profile flink up -d --build
docker compose --profile pipeline --profile flink ps
docker compose --profile pipeline --profile flink down
```

CPU/memory limits and health dependencies are defined beside each service in
`docker-compose.yml`. Configuration can be overridden with `.env` values such
as `MARKET_SYMBOLS`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, and
`BOOK_PUBLISH_INTERVAL_SECONDS`. Keep secrets out of committed files.

## Day 49: handoff checklist

- Architecture and service ownership: this runbook and the Mermaid diagram in
  the repository README.
- Schemas and metric definitions: `docs/data-source-contract.md`,
  `docs/clickhouse-data-model.md`, and `docs/metric-definitions.md`.
- Local deploy/start/stop: this runbook, `docs/kafka-local.md`, and
  `docs/flink-local.md`.
- API and dashboard: `docs/market-api.md` and `docs/frontend-dashboard.md`.
- Keep the Day44 reconciliation JSON, Day45 fault observations, Day46 parity
  evidence, and Day47 benchmark output as timestamped artifacts for review.
- Final code checks:

```bash
PYTHONPATH=src pytest
ruff check src tests scripts
docker compose config -q
```
