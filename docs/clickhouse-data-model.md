# ClickHouse data model (Day 31-33)

## Local service

Compose runs the official `clickhouse/clickhouse-server:26.11-alpine` image
with persistent data in the `clickhouse-data` named volume. HTTP and native
ports are bound to `127.0.0.1` for local access. The local demo credentials
are `crypto` / `crypto-local`; override them with `CLICKHOUSE_USER` and
`CLICKHOUSE_PASSWORD` in an untracked `.env` file before first initialization.
The ClickHouse health check authenticates and runs `SELECT 1`.

The initialization script creates four databases and the first RAW table:

| Layer | Database | Row grain | Purpose | Planned source / next model |
|---|---|---|---|---|
| RAW | `market_raw` | One source record at one Kafka partition and offset | Append-only source payload and ingestion lineage | Kafka raw topics; `events` is created on first initialization |
| DWD | `market_dwd` | One trade; one changed depth level; or one book snapshot | Exact typed trade, depth update, and book snapshot facts | `market.events.valid` and `market.book.state`; DDL is `002_dwd.sql` |
| DWS | `market_dws` | One symbol and fixed window, with a metric family | Reusable windowed trade and order-book metrics | Flink aggregate and metrics topics |
| ADS | `market_ads` | One symbol and serving interval or current-state key | Dashboard and downstream query views | Curated DWS outputs |

## RAW data dictionary

| Column | ClickHouse type | Meaning |
|---|---|---|
| `exchange` | `LowCardinality(String)` | Exchange identifier, currently Binance |
| `market` | `LowCardinality(String)` | Market type, currently Spot |
| `symbol` | `LowCardinality(String)` | Trading pair, such as `BTCUSDT` |
| `source_topic` | `LowCardinality(String)` | Kafka topic that supplied the record |
| `event_type` | `LowCardinality(String)` | Exchange event or normalized record type |
| `exchange_event_time` | `Nullable(DateTime64(3, 'UTC'))` | Exchange timestamp when supplied; kept nullable when absent |
| `received_at` | `DateTime64(3, 'UTC')` | Collector/source receive time used for monthly partitioning |
| `kafka_partition` | `UInt16` | Kafka source partition |
| `kafka_offset` | `UInt64` | Kafka source offset within that partition |
| `raw_payload` | `String` | Original event JSON, preserved without numeric conversion |
| `ingested_at` | `DateTime64(3, 'UTC')` | ClickHouse insert time, defaulted by the server |

The RAW table uses `MergeTree`, monthly partitions on `received_at`, and a
sorting key beginning with exchange, market, symbol, and source topic, followed
by receive time and Kafka coordinates. This supports symbol/time scans and
keeps source lineage available. The table intentionally has no TTL or
deduplication: retention and replay policy need an explicit project decision.

## Layer contracts

- RAW preserves source payloads, receive time, exchange time, and Kafka lineage.
- DWD converts records to exact typed facts, retains source identity, and
  defines event-specific primary grain. Prices and quantities must not use
  binary floating point; Day 32 defines the instrument precision and concrete
  DWD schemas.
- DWS aggregates DWD facts at named event-time or processing-time windows and
  exposes stable, reusable metrics.
- ADS serves dashboard-oriented projections with explicit freshness and
  aggregation semantics. It should be derived from DWS/DWD rather than replace
  source or detailed fact data.

These local databases are logical layer boundaries, not separate services.
The Day 31 deployment does not yet stream Kafka records into ClickHouse; the
tables and loading path are introduced in following days.

## DDL

The idempotent bootstrap DDL is `clickhouse/init/001_layers.sql`. The Day 32
DWD schemas are in `clickhouse/init/002_dwd.sql`; Day 33 DWS/ADS schemas and
the Day 34 time projections are in `clickhouse/init/003_dws_ads.sql`.
`clickhouse/init/004_analytics_time_projection.sql` applies the projection
migration to an existing Day 33 volume. ClickHouse's official
container runs SQL scripts mounted under `/docker-entrypoint-initdb.d` when it
initializes an empty data directory. Since the Day 31 named volume already
exists, apply the new DWD DDL manually:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --multiquery < clickhouse/init/002_dwd.sql
```

## DWD data dictionary

All DWD tables carry `schema_version`, `received_at`, `source_topic`,
`source_partition`, `source_offset`, and server-generated `ingested_at`. The
Kafka coordinates preserve lineage for each flattened DWD row.

| Table | Grain and key | Partition and sort order | Data contract |
|---|---|---|---|
| `market_dwd.trade_events` | One trade, natural key `(symbol, trade_id)` | Monthly by `trade_time`; sorted by `(symbol, trade_time, trade_id)` | Trade and exchange times are UTC milliseconds. `price` and `quantity` use `Decimal(76, 38)`; maker flag preserves Binance `m`. |
| `market_dwd.depth_updates` | One changed price level per depth event, keyed by `(symbol, exchange_event_time, final_update_id, side, price, level_index)` | Monthly by `exchange_event_time`; sorted by `(symbol, exchange_event_time, final_update_id, side, price, level_index)` | `side` is bid/ask. Absolute quantity zero is retained as a delete-level update. Level index preserves input order and repeated levels. |
| `market_dwd.book_snapshots` | One emitted book version, key `(symbol, generated_at, version)` | Monthly by `generated_at`; sorted by `(symbol, generated_at, version)` | Bid/ask arrays retain ordered `(price, quantity)` pairs and book state. `update_id` is nullable for states without a sequence ID. |

### Trade fields

| Column | Type | Meaning |
|---|---|---|
| `schema_version` | `LowCardinality(String)` | DWD contract version |
| `symbol`, `trade_id` | `LowCardinality(String)`, `UInt64` | Pair and Binance trade identifier |
| `price`, `quantity` | `Decimal(76, 38)` | Exact nonnegative numeric values; positive for trades |
| `trade_time`, `exchange_event_time` | `DateTime64(3, 'UTC')` | Binance trade time `T` and event time `E` |
| `buyer_is_market_maker` | `Bool` | Binance `m` field; retained without direction inversion |
| `received_at` | `DateTime64(3, 'UTC')` | Collector receive time |
| `source_topic`, `source_partition`, `source_offset` | String, `UInt16`, `UInt64` | Kafka lineage |
| `ingested_at` | `DateTime64(3, 'UTC')` | ClickHouse insertion time |

### Depth update fields

| Column | Type | Meaning |
|---|---|---|
| `first_update_id`, `final_update_id` | `UInt64` | Binance `U` and `u` sequence range |
| `side` | `Enum8` | `bid` or `ask` |
| `level_index` | `UInt16` | Position in the original side array |
| `price`, `quantity` | `Decimal(76, 38)` | Exact level price and absolute post-update quantity; zero quantity means remove the level |
| `exchange_event_time`, `received_at` | `DateTime64(3, 'UTC')` | Exchange event and local receive timestamps |
| `symbol`, lineage, schema and ingest columns | As defined in DDL | Symbol, source location, contract version, and ClickHouse insert time |

### Book snapshot fields

| Column | Type | Meaning |
|---|---|---|
| `symbol`, `update_id`, `version` | String, `Nullable(UInt64)`, `UInt64` | Pair, optional last depth update ID, and publisher version |
| `generated_at` | `DateTime64(3, 'UTC')` | Snapshot generation time and partition time |
| `state` | `LowCardinality(String)` | Order book lifecycle state |
| `bids`, `asks` | `Array(Tuple(Decimal(76, 38), Decimal(76, 38)))` | Ordered exact `(price, quantity)` levels |
| `received_at` | `DateTime64(3, 'UTC')` | Snapshot object's available receive/generation time |
| `schema_version`, lineage, `ingested_at` | As defined in DDL | Contract version, Kafka source location, and ClickHouse insert time |

`Decimal(76, 38)` stores up to 38 integer and 38 fractional digits. The batch
writer validates every numeric string and rejects non-finite values or values
outside that range; it never rounds. Price and quantity strings are sent over
HTTP JSONEachRow with ClickHouse's numeric-string input setting, so the insert
does not pass through binary floating point. Monthly partitioning follows the
event time for each fact. `ReplacingMergeTree(ingested_at)` provides eventual
collapse for exact replayed rows; use `FINAL` or an explicit `argMax` query if
a query must immediately deduplicate before background merges complete.

## Batch write and precision verification

`ClickHouseDwdWriter` batches trades, flattens each depth event into its bid
and ask level changes, and inserts book snapshots with their level order
preserved. Unit tests validate row shape and exact decimal text. The smoke
script writes one row/batch for each DWD model and queries ClickHouse to assert
that long decimal values compare exactly:

```bash
PYTHONPATH=src python scripts/validation/clickhouse_dwd_smoke.py
```

The smoke script uses a unique trade/update/version ID on each run and leaves
the small validation rows in the local tables for inspection.

## Health and schema checks (WSL Ubuntu)

```bash
docker compose config
docker compose up -d clickhouse
docker compose ps clickhouse
docker compose exec clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --query "SELECT version(), 1 AS healthy"
docker compose exec clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --query "SHOW DATABASES"
docker compose exec clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --query "DESCRIBE TABLE market_raw.events"
```

The expected health result contains `healthy = 1`; `market_raw.events` should
be present alongside the four layer databases. `docker compose down -v` removes
the named database volume and should only be used when intentionally resetting
local ClickHouse data.

## DWS and ADS (Day 33)

`market_dws.trade_window_metrics` and `market_ads.trade_window_overview` store
one Flink trade aggregate per symbol, window type, and window start. Both retain
trade count, exact base/quote quantities, aggressor quantities, delta, CVD,
timestamps, and Kafka source coordinates. `market_dws.book_metrics` retains
trusted order book metrics by symbol, generated time, and book version;
`market_ads.latest_book_metrics` serves the latest version per symbol.
Quantities and prices use `Decimal(76, 38)`. The writer sends decimal strings
through JSONEachRow without converting through float.

All four are `ReplacingMergeTree` tables. Replay may write the same logical key
again; ClickHouse eventually collapses those rows. Queries that need immediate
deduplication should use `FINAL`. The DWS/ADS consumer uses Kafka
`read_committed` and manual commits. It writes a record to DWS and ADS first,
then commits that source offset. If either ClickHouse insert fails, it leaves
the offset uncommitted for retry. A partial DWS success followed by ADS failure
can create a replay duplicate, which the replacement table and `FINAL` handle.
The consumer also accepts older aggregate records that predate `delta_quantity`
and `cvd`: it derives the window delta from buy/sell aggressor quantities and
uses that delta as the only available CVD value for those historical rows.

Apply the Day 33 schema to the existing local volume:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --multiquery < clickhouse/init/003_dws_ads.sql
```

Run the batch-write and reconciliation smoke check:

```bash
PYTHONPATH=src python scripts/validation/clickhouse_analytics_smoke.py
```

Run the Kafka-to-ClickHouse consumer in a separate WSL terminal while Flink is
publishing `market.trade.aggregate` and `market.metrics`:

```bash
PYTHONPATH=src python scripts/ingest/clickhouse_analytics_consumer.py
```

To compare row counts and aggregate totals after streaming, run:

```bash
PYTHONPATH=src python -c 'from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter; w=ClickHouseAnalyticsWriter(); print(w.reconcile_trade_windows()); w.close()'
```

The result has `matches: true` when DWS and ADS deduplicated row counts,
aggregate trade counts, base quantities, and quote volume agree. The smoke
script writes a small unique `DAY33TEST` row and leaves it for inspection.

## Reliability, audit, and backfill (Day 35)

The analytics writer retries ClickHouse network/timeouts and HTTP 408, 425,
429, and 5xx responses up to three attempts with exponential backoff. Other
HTTP errors fail immediately. The streaming consumer commits offsets only
after both DWS and ADS writes succeed. Invalid JSON and invalid analytics rows
are first written to `market_ops.quality_audit`; their offsets are committed
only after that audit succeeds. A ClickHouse outage leaves the offset pending
for Kafka redelivery. Because DWS and ADS writes are separate, an outage after
the DWS insert can replay that same logical row; query with `FINAL` to collapse
retries.

Event-time trade windows allow 60 seconds of late correction. A correction
emits a full replacement aggregate with an increasing `window_revision` and
is recorded in quality audit. `ReplacingMergeTree(ingested_at)` keeps the
latest ingested correction for the same symbol/window key; use `FINAL` for
immediate results. Processing-time windows are not revised by event-time
late arrivals.

Apply the Day 35 additive schema to an existing ClickHouse volume:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --multiquery < clickhouse/init/005_reliability_audit.sql
```

The JSONL backfill input is one object per line with the original Kafka topic,
partition, offset, and decoded value. `value` may be a JSON object or a JSON
string. Keep each partition's records in increasing offset order so corrections
are replayed after the earlier window value. The backfill writes the existing
DWS/ADS tables using those source coordinates, audits rejected rows, and
records `RUNNING`, `COMPLETED`, or `FAILED` in `market_ops.backfill_runs`.
Replaying the same file is safe for the logical DWS/ADS keys; inspect with
`FINAL`.

```bash
PYTHONPATH=src python scripts/ingest/clickhouse_analytics_backfill.py archive.jsonl
```

Review data quality and backfill runs:

```bash
docker compose exec clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --query "SELECT issue_code, count() FROM market_ops.quality_audit FINAL GROUP BY issue_code ORDER BY issue_code"
docker compose exec clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --query "SELECT run_id, status, records_read, records_written, records_rejected, error FROM market_ops.backfill_runs FINAL ORDER BY started_at DESC LIMIT 10"
```

## Query layout optimization and benchmark (Day 34)

The original `ORDER BY (symbol, window_type, window_start)` remains the primary
layout because per-symbol chart/history queries filter by symbol and time. A
market-wide recent-window query filters by time without a symbol; the time field
is last in that primary key. Day 34 adds a `by_window_start` projection to the
DWS and ADS trade-window tables, ordered by `(window_start, symbol, window_type)`.
ClickHouse can now prune time ranges for the market-wide query while retaining
the original layout for per-symbol reads. The projection stores only columns
used by the overview query. Since these are `ReplacingMergeTree` tables, their
`deduplicate_merge_projection_mode` is `rebuild` so replacement merges keep
projection parts consistent.

For an existing local volume, apply the additive migration:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-crypto}" \
  --password "${CLICKHOUSE_PASSWORD:-crypto-local}" \
  --multiquery < clickhouse/init/004_analytics_time_projection.sql
```

The benchmark creates two temporary tables with the same 100,800 generated
window rows, measures the original symbol-first layout and the time projection
for the same all-symbol last-hour query, checks that results match, and drops
both tables. It warms each layout and reports the median of five measured runs:

```bash
PYTHONPATH=src python scripts/validation/clickhouse_analytics_benchmark.py
```

Measured locally against ClickHouse 26.11.25.11:

| Layout | Median rows read | Median bytes read | Median server time | Result |
|---|---:|---:|---:|---|
| Symbol-first primary key | 100,800 | 2,524,295 | 5.630 ms | 200 symbols, 10,786 trades, volume 5,964.09 |
| Time-first projection | 10,800 | 274,208 | 3.537 ms | Same aggregates |

This run reduced rows read by 9.33x and bytes read by about 89%. Wall time was
15.927 ms versus 15.491 ms on the local Docker host, so latency differences at
this small scale are noisy; scanned rows/bytes show the projection pruning
effect more reliably. The benchmark output is regenerated on each run and
depends on local CPU, disk, and cache state.
