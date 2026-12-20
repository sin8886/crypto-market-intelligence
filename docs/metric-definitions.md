# Market metric definitions (Day 36)

This file is the contract for the metrics emitted by the Flink market job and
stored in ClickHouse. Prices, quantities, and totals use decimal arithmetic;
ratio intermediates use 34 significant digits with round-half-even
(`MathContext.DECIMAL128` in Java and a 34-digit Python `Decimal` context).
Any final result with more than 38 fractional digits is rounded to scale 38
with round-half-even to fit `Decimal(76, 38)`. No metric calculation uses
binary floating point.

## Trade metrics

| Metric | Formula | Unit | Null / invalid behavior |
|---|---|---|---|
| `trade_count` | Number of accepted, deduplicated trades in the window | trades (integer count) | Zero is valid for an empty aggregate internally; the streaming window emits only windows containing a trade. Negative is invalid. |
| `base_quantity` | `sum(q)` | Base asset (for example, BTC) | Must be finite and nonnegative; a trade input quantity must be positive. |
| `quote_volume` | `sum(p × q)` | Quote asset (for example, USDT) | Must be finite and nonnegative; price and quantity must be positive. Product and sum preserve decimal precision. |
| `buy_aggressor_quantity` | `sum(q)` where Binance `m = false` | Base asset | Nonnegative. `m=false` means the buyer was the taker/aggressor. |
| `sell_aggressor_quantity` | `sum(q)` where Binance `m = true` | Base asset | Nonnegative. `m=true` means the seller was the taker/aggressor. |
| `delta_quantity` | `buy_aggressor_quantity − sell_aggressor_quantity` | Signed base asset | Signed values are valid; missing legacy values are derived from the two aggressor quantities. |
| `cvd` | Previous CVD + current window delta | Signed base asset | Maintained separately for event-time and processing-time streams. When an event-time window is corrected, replace its previous delta: `current CVD − prior window delta + corrected window delta`. |

### Trade grain and time

The logical grain is `(symbol, window_type, window_start)`, with one 10-second
tumbling window per symbol and window type. `window_type` is `event_time` or
`processing_time`. Times are UTC; source exchange event time is milliseconds.
Event-time windows accept corrections for 60 seconds after the window cleanup
time. Each full replacement carries a strictly increasing `window_revision`.
Processing-time windows do not receive late-event corrections. DWS and ADS
store the same aggregate grain.

## Trusted order-book snapshot metrics

| Metric | Formula | Unit | Null / invalid behavior |
|---|---|---|---|
| `best_bid_price` | Maximum bid price | Quote / base | Required for a trusted snapshot. Price must be positive. |
| `best_ask_price` | Minimum ask price | Quote / base | Required for a trusted snapshot. Price must be positive. |
| `spread` | `best_ask_price − best_bid_price` | Quote / base | Requires both sides and an uncrossed book (`ask > bid`). Missing side is null in the in-memory order book; crossed/locked snapshots are invalid and quarantined by Flink. |
| `mid_price` | `(best_bid_price + best_ask_price) / 2` | Quote / base | Requires both sides and an uncrossed book. Missing side is null in memory; invalid snapshots are quarantined. |
| `bid_depth` | Sum of the 20 highest bid levels' quantities | Base asset | Zero is valid for an empty in-memory side. Published snapshots require nonempty levels with positive quantities. |
| `ask_depth` | Sum of the 20 lowest ask levels' quantities | Base asset | Same rule as bid depth. |
| `depth_imbalance` | `(bid_depth − ask_depth) / (bid_depth + ask_depth)` | Dimensionless, range `[-1, 1]` | Null when total depth is zero. Otherwise use 34 significant digits, round-half-even. |
| `microprice` | `(ask × bid_quantity + bid × ask_quantity) / (bid_quantity + ask_quantity)` | Quote / base | Null if a BBO side is unavailable or BBO total quantity is zero. Otherwise use 34 significant digits, round-half-even. |

Only `synchronized` book snapshots with valid positive levels and an uncrossed
BBO produce trusted metrics. Invalid, stale, unsynchronized, or crossed
snapshots are quarantined rather than represented as zero-valued metrics.
The logical snapshot grain is `(symbol, generated_at, book_version)`; the ADS
latest-book view keeps the latest version per symbol. Depth is limited to the
top 20 levels on each side.

## Precision and validation rules

- Binance prices and quantities arrive as decimal strings. Parse them directly
  to decimal types and retain exact values through multiplication and sums.
- ClickHouse stores these numeric columns as `Decimal(76, 38)`. Reject
  non-finite values and values outside that range; never silently round an
  input decimal.
- Ratios (`depth_imbalance` and `microprice`) can be repeating decimals. Use
  34 significant decimal digits and round-half-even in both Java and Python;
  then constrain any result beyond 38 fractional digits to the ClickHouse
  storage scale with round-half-even. Mid-price also follows the scale-38
  storage rule when averaging two scale-38 prices needs a 39th fractional digit.
- Missing required trade fields, malformed decimals, nonpositive trade price
  or quantity, nonpositive book prices/quantities, invalid time values, and
  crossed/locked trusted books are invalid inputs. They are rejected or
  quarantined; do not substitute zero or an empty string for a missing value.
- A mathematically undefined order-book ratio is `null` in memory. The Flink
  trusted-snapshot path rejects empty sides, so valid emitted book metrics
  should have nonzero depth and BBO quantity denominators.
- `received_at` is processing/ingestion time and must not be substituted for
  exchange event time or window boundaries. All serialized timestamps include
  a UTC offset or `Z`.

## Formula regression tests

Flink's shared Java formula functions are covered by
`flink-job/src/test/java/com/crypto/MetricFormulasTest.java`. Python book
formula and null behavior is covered by `tests/test_orderbook.py`.
Run both suites with:

```bash
PYTHONPATH=src pytest tests/test_orderbook.py
mvn -f flink-job/pom.xml -Dmaven.repo.local=/tmp/crypto-m2 test
```
