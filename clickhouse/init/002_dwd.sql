CREATE TABLE IF NOT EXISTS market_dwd.trade_events
(
    schema_version LowCardinality(String),
    symbol LowCardinality(String),
    trade_id UInt64,
    price Decimal(76, 38),
    quantity Decimal(76, 38),
    trade_time DateTime64(3, 'UTC'),
    exchange_event_time DateTime64(3, 'UTC'),
    buyer_is_market_maker Bool,
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(trade_time)
ORDER BY (symbol, trade_time, trade_id);

CREATE TABLE IF NOT EXISTS market_dwd.depth_updates
(
    schema_version LowCardinality(String),
    symbol LowCardinality(String),
    first_update_id UInt64,
    final_update_id UInt64,
    side Enum8('bid' = 1, 'ask' = 2),
    level_index UInt16,
    price Decimal(76, 38),
    quantity Decimal(76, 38),
    exchange_event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(exchange_event_time)
ORDER BY (symbol, exchange_event_time, final_update_id, side, price, level_index);

CREATE TABLE IF NOT EXISTS market_dwd.book_snapshots
(
    schema_version LowCardinality(String),
    symbol LowCardinality(String),
    update_id Nullable(UInt64),
    version UInt64,
    generated_at DateTime64(3, 'UTC'),
    state LowCardinality(String),
    bids Array(Tuple(Decimal(76, 38), Decimal(76, 38))),
    asks Array(Tuple(Decimal(76, 38), Decimal(76, 38))),
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(generated_at)
ORDER BY (symbol, generated_at, version);
