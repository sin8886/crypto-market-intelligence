CREATE TABLE IF NOT EXISTS market_dws.trade_window_metrics
(
    symbol LowCardinality(String),
    window_type Enum8('event_time' = 1, 'processing_time' = 2),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    window_revision UInt64 DEFAULT 1,
    trade_count UInt64,
    base_quantity Decimal(76, 38),
    quote_volume Decimal(76, 38),
    buy_aggressor_quantity Decimal(76, 38),
    sell_aggressor_quantity Decimal(76, 38),
    delta_quantity Decimal(76, 38),
    cvd Decimal(76, 38),
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
    PROJECTION by_window_start
    (
        SELECT symbol, window_type, window_start, trade_count, base_quantity, quote_volume
        ORDER BY (window_start, symbol, window_type)
    )
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_type, window_start)
SETTINGS deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE IF NOT EXISTS market_dws.book_metrics
(
    symbol LowCardinality(String),
    book_version UInt64,
    update_id UInt64,
    generated_at DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    best_bid_price Decimal(76, 38),
    best_bid_quantity Decimal(76, 38),
    best_ask_price Decimal(76, 38),
    best_ask_quantity Decimal(76, 38),
    spread Decimal(76, 38),
    mid_price Decimal(76, 38),
    bid_depth Decimal(76, 38),
    ask_depth Decimal(76, 38),
    depth_imbalance Decimal(76, 38),
    microprice Decimal(76, 38),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(book_version)
PARTITION BY toYYYYMM(generated_at)
ORDER BY (symbol, generated_at, book_version);

CREATE TABLE IF NOT EXISTS market_ads.trade_window_overview
(
    symbol LowCardinality(String),
    window_type Enum8('event_time' = 1, 'processing_time' = 2),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    window_revision UInt64 DEFAULT 1,
    trade_count UInt64,
    base_quantity Decimal(76, 38),
    quote_volume Decimal(76, 38),
    buy_aggressor_quantity Decimal(76, 38),
    sell_aggressor_quantity Decimal(76, 38),
    delta_quantity Decimal(76, 38),
    cvd Decimal(76, 38),
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
    PROJECTION by_window_start
    (
        SELECT symbol, window_type, window_start, trade_count, base_quantity, quote_volume
        ORDER BY (window_start, symbol, window_type)
    )
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_type, window_start)
SETTINGS deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE IF NOT EXISTS market_ads.latest_book_metrics
(
    symbol LowCardinality(String),
    book_version UInt64,
    update_id UInt64,
    generated_at DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    best_bid_price Decimal(76, 38),
    best_bid_quantity Decimal(76, 38),
    best_ask_price Decimal(76, 38),
    best_ask_quantity Decimal(76, 38),
    spread Decimal(76, 38),
    mid_price Decimal(76, 38),
    bid_depth Decimal(76, 38),
    ask_depth Decimal(76, 38),
    depth_imbalance Decimal(76, 38),
    microprice Decimal(76, 38),
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(book_version)
ORDER BY symbol;
