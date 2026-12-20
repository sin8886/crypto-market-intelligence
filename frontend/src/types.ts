export type SymbolCode = "BTCUSDT" | "ETHUSDT";

export interface Overview {
  status: "ok";
  clickhouse: "connected";
  latest_trade_window: string | null;
  latest_book_snapshot: string | null;
  quality_issue_count: number;
}

export interface BookMetrics {
  symbol: string;
  book_version: number;
  update_id: number;
  generated_at: string;
  received_at: string;
  best_bid_price: string;
  best_bid_quantity: string;
  best_ask_price: string;
  best_ask_quantity: string;
  spread: string;
  mid_price: string;
  bid_depth: string;
  ask_depth: string;
  depth_imbalance: string;
  microprice: string;
}

export interface TradeMetric {
  symbol: string;
  window_type: "event_time" | "processing_time";
  window_start: string;
  window_end: string;
  window_revision: number;
  trade_count: number;
  base_quantity: string;
  quote_volume: string;
  buy_aggressor_quantity: string;
  sell_aggressor_quantity: string;
  delta_quantity: string;
  cvd: string;
  received_at: string;
}

export interface QualityResponse {
  total: number;
  by_code: Array<{ issue_code: string; count: number; latest_at: string }>;
}

export interface RawReplayResponse {
  total: number;
  total_gaps: number;
  has_more: boolean;
  next_offset: number | null;
  events: Array<{ record: { raw_payload: string } }>;
}

export interface Candle {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}
