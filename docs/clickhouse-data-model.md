# ClickHouse data model (Day 31-32)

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
DWD schemas are in `clickhouse/init/002_dwd.sql`. ClickHouse's official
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
