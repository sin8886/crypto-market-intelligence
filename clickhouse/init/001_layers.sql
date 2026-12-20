CREATE DATABASE IF NOT EXISTS market_raw;
CREATE DATABASE IF NOT EXISTS market_dwd;
CREATE DATABASE IF NOT EXISTS market_dws;
CREATE DATABASE IF NOT EXISTS market_ads;
CREATE DATABASE IF NOT EXISTS market_ops;

CREATE TABLE IF NOT EXISTS market_raw.events
(
    exchange LowCardinality(String),
    market LowCardinality(String),
    symbol LowCardinality(String),
    source_topic LowCardinality(String),
    event_type LowCardinality(String),
    exchange_event_time Nullable(DateTime64(3, 'UTC')),
    received_at DateTime64(3, 'UTC'),
    kafka_partition UInt16,
    kafka_offset UInt64,
    raw_payload String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(received_at)
ORDER BY (exchange, market, symbol, source_topic, received_at, kafka_partition, kafka_offset);
