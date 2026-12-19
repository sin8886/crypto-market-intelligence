# Binance Spot Market Data Source Contract

- **Project:** Crypto Market Intelligence Platform
- **Market:** Binance Spot
- **Symbols:** BTCUSDT, ETHUSDT
- **Verification date:** 2026-12-19
- **Scope:** Public market data only; no private account streams or trading endpoints.

## 1. REST Order Book Snapshot

### 1.1 Endpoint

- **Method:** `GET`
- **Path:** `/api/v3/depth`
- **Production market-data base URL:** `https://data-api.binance.vision`
- **Full endpoint:** `https://data-api.binance.vision/api/v3/depth`
- **Authentication:** Not required for public market data.

### 1.2 Request parameters

| Parameter | Type | Required | Contract |
|---|---|---|---|
| `symbol` | STRING | Yes | Trading pair, e.g. `BTCUSDT` |
| `limit` | INT | No | Default: 100; maximum: 7500 |

### 1.3 Response fields

| Field | Type | Meaning |
|---|---|---|
| `lastUpdateId` | Integer | Last order-book update ID included in the snapshot |
| `bids` | Array | Bid price levels |
| `asks` | Array | Ask price levels |

Each entry in `bids` and `asks` contains two string values: `price` and `quantity`.

Preserve the original string representation. Use `Decimal` or an equivalent exact numeric representation for calculations. Do not use binary floating-point values.

### 1.4 Rate limits and error handling

- Binance Spot REST API limits are IP-based.
- Retrieve the current rate-limit configuration from `GET /api/v3/exchangeInfo` and its `rateLimits` field.
- Monitor response headers such as `X-MBX-USED-WEIGHT-*` to track consumed request weight.
- HTTP 429 indicates that a rate limit has been exceeded. Respect the `Retry-After` header when present.
- Repeatedly violating rate limits may result in HTTP 418 and a temporary IP ban.
- Do not hardcode global request limits as permanent values. Treat exchange-provided configuration and response headers as the runtime source of truth.
- The request weight for `GET /api/v3/depth` depends on the requested `limit`. Verify the current endpoint-specific weight table before configuring snapshot request limits.


### 1.5 Depth snapshot request weight (verified 2026-12-19)

| Requested limit | Request weight |
|---|---:|
| 1–100 | 5 |
| 101–500 | 25 |
| 501–1000 | 50 |
| 1001–5000 | 250 |
| 5001–7500 | 500 |

### 1.6 WebSocket Diff Depth Stream

#### Stream configuration

- **Stream:** `<symbol>@depth@100ms`
- **Symbols:** `btcusdt`, `ethusdt`
- **Update speed:** 100ms
- **Purpose:** Maintain a local Market-by-Price (MBP) order book using incremental price-level updates.
- **Production WebSocket endpoint:** `wss://data-stream.binance.vision:443`

#### Event fields

| Field | Type | Meaning |
|---|---|---|
| `e` | STRING | Event type: `depthUpdate` |
| `E` | Integer | Exchange event time |
| `s` | STRING | Symbol |
| `U` | Integer | First update ID in the event |
| `u` | Integer | Final update ID in the event |
| `b` | Array | Bid price-level updates |
| `a` | Array | Ask price-level updates |

Each entry in `b` and `a` contains two strings: price and absolute quantity.

#### Snapshot synchronization procedure

1. Open the Diff Depth WebSocket stream and buffer incoming events.
2. Record the first buffered event's `U`.
3. Request a REST depth snapshot.
4. If snapshot `lastUpdateId` is less than the first buffered event's `U`, request another snapshot.
5. Discard buffered events whose `u` is less than or equal to snapshot `lastUpdateId`.
6. The first remaining event must bridge the snapshot sequence: `U <= lastUpdateId + 1 <= u`.
7. Initialize the local order book from the snapshot and use its `lastUpdateId` as the local update ID.
8. Apply the remaining buffered events in order, followed by subsequent events.

#### Incremental update rules

- If event `u` is less than the local update ID, ignore the stale event.
- If event `U` is greater than local update ID plus one, a sequence gap exists. Invalidate the local order book and restart snapshot synchronization.
- Otherwise, apply the event's absolute quantities to the corresponding price levels.
- A quantity of zero removes that price level.
- A non-zero quantity inserts or replaces that price level.
- After applying an event, update the local update ID to event `u`.

#### Data limitations

- This is a Market-by-Price (MBP) order book, not Market-by-Order (MBO).
- The initial snapshot is limited to a maximum of 7500 price levels per side.
- Price levels outside the initial snapshot are unknown until subsequent depth events update them; the local book must not be treated as a complete representation of all market depth.
- Price and quantity values must remain strings at the raw-data boundary and use exact decimal arithmetic for calculations.

#### Official reference

- Binance Spot WebSocket Streams: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
- Binance Spot REST API: https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md

**Verified against official documentation on:** 2026-12-19.


#### WebSocket URL construction

- Base URL: `wss://data-stream.binance.vision:443`
- Raw stream: `wss://data-stream.binance.vision:443/ws/<streamName>`
- Combined stream: `wss://data-stream.binance.vision:443/stream?streams=<streamName1>/<streamName2>`
- Stream names must use lowercase symbols, e.g. `btcusdt@depth@100ms`.
- The base URL alone is not a complete subscription URL.


### 1.7 Trade Stream

- **Stream:** `<symbol>@trade`
- **Symbols:** `btcusdt`, `ethusdt`
- **Update speed:** Real-time
- **Purpose:** Capture individual executed trades.

| Field | Type | Meaning |
|---|---|---|
| `e` | STRING | Event type: `trade` |
| `E` | Integer | Exchange event time |
| `s` | STRING | Symbol |
| `t` | Integer | Trade ID |
| `p` | STRING | Trade price |
| `q` | STRING | Trade quantity |
| `T` | Integer | Trade execution time |
| `m` | Boolean | Whether the buyer is the market maker |
| `M` | Boolean | Ignore field |

- Trade IDs identify individual trades within a symbol.
- Preserve `p` and `q` as original strings in raw data.
- Use `Decimal` or equivalent exact arithmetic for calculations.
- `m = true` means the buyer was the maker; the seller was the taker.
- Use `T` as trade time and retain `E` separately as exchange event time.


### 1.8 Book Ticker Stream

- **Stream:** `<symbol>@bookTicker`
- **Symbols:** `btcusdt`, `ethusdt`
- **Purpose:** Capture the best bid and best ask price levels.

| Field | Type | Meaning |
|---|---|---|
| `u` | Integer | Order book update ID |
| `s` | STRING | Symbol |
| `b` | STRING | Best bid price |
| `B` | STRING | Best bid quantity |
| `a` | STRING | Best ask price |
| `A` | STRING | Best ask quantity |

- Preserve all price and quantity values as strings in raw data.
- Use exact decimal arithmetic for calculations.
- Calculate spread as `best_ask_price - best_bid_price`.
- Calculate mid-price as `(best_bid_price + best_ask_price) / 2`.
- This stream provides top-of-book information only; it does not replace the full Diff Depth order book.


### 1.9 Kline Stream

- **Stream:** `<symbol>@kline_1m`
- **Symbols:** `btcusdt`, `ethusdt`
- **Interval:** 1 minute (`1m`)
- **Update frequency:** Every 2 seconds.
- **Timezone:** UTC by default.
- **Purpose:** Capture OHLCV candlestick updates.

#### Outer event fields

| Field | Type | Meaning |
|---|---|---|
| `e` | STRING | Event type: `kline` |
| `E` | Integer | Exchange event time |
| `s` | STRING | Symbol |
| `k` | Object | Kline/candlestick data |

#### Kline object fields

| Field | Type | Meaning |
|---|---|---|
| `t` | Integer | Kline start time |
| `T` | Integer | Kline close time |
| `s` | STRING | Symbol |
| `i` | STRING | Kline interval |
| `f` | Integer | First trade ID in this kline |
| `L` | Integer | Last trade ID in this kline |
| `o` | STRING | Open price |
| `c` | STRING | Close price |
| `h` | STRING | High price |
| `l` | STRING | Low price |
| `v` | STRING | Base asset volume |
| `n` | Integer | Number of trades |
| `x` | Boolean | Whether the kline is closed |
| `q` | STRING | Quote asset volume |
| `V` | STRING | Taker-buy base asset volume |
| `Q` | STRING | Taker-buy quote asset volume |
| `B` | STRING | Ignore field |

#### Processing rules

- Preserve all price and volume values as strings in raw data.
- Use exact decimal arithmetic for calculations.
- Treat `x = false` as an in-progress kline update.
- Treat `x = true` as a closed kline.
- Do not treat an in-progress kline as final historical data.
- Retain both kline start time and close time.


### 1.10 WebSocket connection lifecycle and limits

#### Connection lifecycle

- A single WebSocket connection is valid for a maximum of 24 hours.
- The collector must support planned connection rotation before the 24-hour expiration.
- The server sends a Ping frame every 20 seconds.
- Respond to each Ping with a Pong carrying the same payload as soon as possible.
- Failure to respond within one minute causes the connection to be disconnected.
- A `serverShutdown` event may announce an upcoming server-side shutdown. The collector should establish a replacement connection promptly.

#### Connection limits

| Limit | Official rule |
|---|---|
| Client-to-server messages | Maximum 5 messages per second per connection |
| Counted messages | Ping frames, Pong frames, and JSON control messages |
| Streams per connection | Maximum 1024 |
| Connection attempts | Maximum 300 per 5 minutes per IP address |

#### Collector engineering requirements

- Use bounded exponential backoff with jitter for unexpected disconnections.
- Do not reconnect in a tight loop.
- Rotate connections before the 24-hour lifetime expires.
- Establish and validate the replacement connection before retiring the old connection when feasible.
- Record connection IDs, connect/disconnect timestamps, reconnect attempts, close codes, and disconnection reasons.
- After reconnecting, verify data continuity. For Diff Depth, rebuild the local order book using a fresh REST snapshot and the documented update-ID synchronization procedure.
- Keep subscription and control messages within the 5-message-per-second limit, including protocol Ping/Pong frames.

#### Official reference

- Binance Spot WebSocket Streams: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md

**Verified against official documentation on:** 2026-12-19.


### 1.11 Common data handling contract

#### Timestamp handling

- Store timestamps in UTC.
- Preserve the original exchange event timestamp and trade timestamp separately when both are available.
- Record the local collector receive timestamp independently.
- Binance timestamps are milliseconds by default. Do not assume microseconds unless the connection explicitly requests `timeUnit=MICROSECOND`.
- Preserve the original timestamp value and its declared precision in raw records.

#### Numeric precision

- Preserve original exchange price and quantity strings in raw records.
- Do not convert price or quantity values to binary floating-point numbers during ingestion.
- Use Python `Decimal` or an equivalent exact representation for calculations.
- Do not silently round or normalize raw exchange values.

#### Raw event preservation

- Preserve the original JSON payload before normalization.
- Record the exchange, market type, symbol, event type, receive time, and schema version for each event.
- Keep exchange event time and trade time as separate fields where applicable.
- Do not silently discard unknown fields. Retain them in the raw payload for future schema evolution.

#### Data quality requirements

- Validate that the event symbol matches the subscribed symbol.
- Validate required fields and their expected data types.
- Detect duplicate trade IDs within the same symbol.
- Monitor event receive delays and connection interruptions.
- Detect Diff Depth update-ID gaps and invalidate an unsynchronized local order book.
- Distinguish in-progress Kline updates from closed Klines.
- Record malformed messages and processing failures without silently losing evidence.

#### Scope boundary

- The project uses Binance Spot public market data.
- The order book is Market-by-Price (MBP), not Market-by-Order (MBO).
- No private account data, order execution, or trading functionality is included.


