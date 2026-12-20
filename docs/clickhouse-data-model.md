# ClickHouse data model (Day 31)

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
| DWD | `market_dwd` | One normalized business event | Exact typed trade, depth update, and book snapshot facts | `market.events.valid` and `market.book.state`; detailed schemas are Day 32 |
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

The idempotent bootstrap DDL is `clickhouse/init/001_layers.sql`. ClickHouse's
official container runs SQL scripts mounted under
`/docker-entrypoint-initdb.d` when it initializes an empty data directory.
If the named volume already exists, the init script will not be replayed;
apply the DDL manually with `clickhouse-client` when extending an existing
volume.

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
