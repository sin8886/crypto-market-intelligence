CREATE DATABASE IF NOT EXISTS market_ops;

ALTER TABLE market_dws.trade_window_metrics
    ADD COLUMN IF NOT EXISTS window_revision UInt64 DEFAULT 1 AFTER window_end;

ALTER TABLE market_ads.trade_window_overview
    ADD COLUMN IF NOT EXISTS window_revision UInt64 DEFAULT 1 AFTER window_end;

CREATE TABLE IF NOT EXISTS market_ops.quality_audit
(
    source_topic LowCardinality(String),
    source_partition UInt16,
    source_offset UInt64,
    symbol LowCardinality(String),
    issue_code LowCardinality(String),
    detail String,
    raw_payload String,
    audited_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(audited_at)
ORDER BY (source_topic, source_partition, source_offset, issue_code);

CREATE TABLE IF NOT EXISTS market_ops.backfill_runs
(
    run_id String,
    source_path String,
    status Enum8('RUNNING' = 1, 'COMPLETED' = 2, 'FAILED' = 3),
    started_at DateTime64(3, 'UTC'),
    finished_at Nullable(DateTime64(3, 'UTC')),
    updated_at DateTime64(3, 'UTC'),
    records_read UInt64,
    records_written UInt64,
    records_rejected UInt64,
    error String
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY run_id;
