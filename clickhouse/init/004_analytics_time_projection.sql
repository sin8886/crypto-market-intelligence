-- Keep the symbol-first sorting keys for per-symbol lookups, and add a
-- time-first projection for dashboard queries spanning all symbols. Rebuild
-- affected projection parts when ReplacingMergeTree compacts/deduplicates.
ALTER TABLE market_dws.trade_window_metrics
    MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild';

ALTER TABLE market_dws.trade_window_metrics
    ADD PROJECTION IF NOT EXISTS by_window_start
    (
        SELECT symbol, window_type, window_start, trade_count, base_quantity, quote_volume
        ORDER BY (window_start, symbol, window_type)
    );

ALTER TABLE market_dws.trade_window_metrics
    MATERIALIZE PROJECTION by_window_start;

ALTER TABLE market_ads.trade_window_overview
    MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild';

ALTER TABLE market_ads.trade_window_overview
    ADD PROJECTION IF NOT EXISTS by_window_start
    (
        SELECT symbol, window_type, window_start, trade_count, base_quantity, quote_volume
        ORDER BY (window_start, symbol, window_type)
    );

ALTER TABLE market_ads.trade_window_overview
    MATERIALIZE PROJECTION by_window_start;
