# Days 43–49 execution evidence (2026-12-20)

## Day 45 — local fault recovery

Restarted the market collector, Kafka broker, Flink TaskManager, and paused/unpaused ClickHouse while the local pipeline was running. At final inspection the collector, Kafka, ClickHouse, archive consumer, DWD consumer, analytics consumer, and Flink job were running/healthy. The Flink job remained `RUNNING`; the raw-archive and DWD consumer groups had zero lag across populated partitions. The analytics consumer was still catching up on the high-volume `market.metrics` topic (19 messages on one partition, 1 on the other); trade-aggregate lag was 1 per partition. This verifies service recovery, while analytics catch-up was still in progress at measurement time.

## Day 46 — online versus replayed order book

Not passed. Inspection found the root cause: `orderbook-state-publisher` and `market-collector` each open an independent Binance depth WebSocket. Their update IDs therefore do not identify the same sequence, so waiting longer cannot guarantee a replayable matching interval. A trial publisher consuming the Kafka RAW stream also hit depth sequence gaps because it does not buffer Kafka updates across the REST snapshot request; that trial was reverted and the stable publisher restored. The acceptance check still needs a Kafka-backed snapshot bridge that buffers depth events during REST snapshot loading, followed by replay against those same archived events.

## Day 47 — storage and analytics performance

### RAW storage capture

Ran the four-stream Binance capture for 60 connected seconds. It received and persisted 3,507 events (BTC depth 605, BTC trades 1,726, ETH depth 565, ETH trades 611), at 58.4 events/second. JSONL reconciliation passed with no malformed lines or receive/persist count differences. Writer errors: none; queue peak: 187/20,000; RSS peak: 36.4 MiB; output: 1.71 MiB.

### ClickHouse analytics benchmark

Five runs per layout over 100,800 rows per table produced equal results (200 result rows, 10,786 trades, quote volume 5,964.09). Time projection reduced median rows read from 100,800 to 10,800 (9.33×); wall P95 improved from 7.868 ms to 4.518 ms, and server P95 from 6.335 ms to 3.059 ms. Seeding throughput was 53,127 rows/second/table.

## Days 43, 44, 48, 49

Implementation and focused checks were completed in the preceding work. Day 46 remains the outstanding acceptance item; repeat its parity capture with a continuous archived interval before marking the full 43–49 block complete.
