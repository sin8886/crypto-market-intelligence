# Local Flink

Compose builds a Flink 1.20.1 image with Kafka connector 3.3.0-1.20 and its
Kafka client dependency. The pinned connector versions are defined in
`flink-job/Dockerfile` and `flink-job/pom.xml`; no host-side JAR downloads or
`/tmp` bind mounts are needed. The JobManager Web UI is exposed on port 8081.
Checkpoints use the shared named `flink-checkpoints` volume. JobManager and
TaskManager have explicit CPU/memory bounds. This single-node setup is for
local development; the local filesystem checkpoint volume is not HA storage.

## Start and submit the example job (WSL Ubuntu)

```bash
docker compose config
docker compose up -d --build flink-jobmanager flink-taskmanager
docker compose ps
docker compose exec flink-jobmanager sh -lc 'ls -1 /opt/flink/lib | grep -E "flink-connector-kafka|kafka-clients"'
```

Open <http://localhost:8081> to check the Flink dashboard.

## Build and submit the market validation job

Run Maven from the repository root. The explicit local repository avoids a
Windows Maven path in WSL settings:

```bash
mvn -f flink-job/pom.xml -Dmaven.repo.local=/tmp/crypto-m2 -DskipTests clean package
docker cp flink-job/target/market-validation-job-1.0.0.jar "$(docker compose ps -q flink-jobmanager):/tmp/market-validation-job.jar"
docker compose exec flink-jobmanager /opt/flink/bin/flink run -d -m flink-jobmanager:8081 /tmp/market-validation-job.jar --brokers kafka:29092
```

The job reads `market.depth.raw` and `market.trade.raw`, sends valid events to
`market.events.valid`, and sends invalid records with a reason code to
`market.quarantine.raw`. Create the topics before submission:

```bash
docker compose run --rm kafka-topics
```

## Event time and late records (Day 27)

The job uses Binance's `E` field as event time and emits watermarks with five
seconds of bounded out-of-order tolerance. Kafka partitions with no records for
one second are marked idle so they do not hold back the shared watermark. Valid
records keep the source fields and add `exchange_event_time` (UTC ISO-8601) and
`received_at` (UTC ISO-8601, when Flink processes the record). A valid record
whose event time is at or behind the current watermark is sent to
`market.quarantine.raw` with reason
code `LATE_EVENT`; late records are not silently discarded. Invalid records
use a neutral timestamp and do not advance the event-time watermark.

To verify, submit two valid trades to `market.trade.raw` in this order: a
trade whose `E` is several seconds ahead of current time, followed by one with
an `E` several seconds behind it. The first advances the watermark; the second
should appear in `market.quarantine.raw` with `LATE_EVENT`, its exchange time,
receive time, watermark, and original payload. A normal in-order event should
appear in `market.events.valid` with distinct `exchange_event_time` and
`received_at` fields.

## Trade deduplication and windows (Day 28)

Trade IDs are deduplicated per symbol with 24-hour keyed state. A repeated ID
is routed to `market.quarantine.raw` with reason code `DUPLICATE_TRADE`; depth
events pass through unchanged. Deduplicated trades feed 10-second tumbling
event-time and processing-time windows. Both summaries are written to
`market.trade.aggregate` with a `window_type`, event count, base quantity,
quote volume, and buy/sell aggressor quantities. Decimal quantities and volume
are accumulated with `BigDecimal` and serialized as decimal strings.

Recreate the topics after updating Compose, then rebuild and submit the job.
To verify, send the same trade ID twice and check that only one copy reaches
`market.events.valid` while the repeat reaches quarantine. For window output,
wait for the processing-time window to close; an event-time summary appears
when its window end is passed by the watermark.

## Trade and trusted-book metrics (Day 29)

Each 10-second trade window includes aggressor buy/sell quantities, `delta_quantity`
(buy minus sell), and cumulative `cvd`. Quote notional is `quote_volume` and
base quantity is `base_quantity`; all are decimal strings. Trade direction
follows Binance `m`: `false` is buyer-aggressor and `true` is seller-aggressor.
The `cvd` field is maintained independently for event-time and processing-time
window streams.

The job also consumes `market.book.state`. It publishes BBO, spread, mid-price,
top-20 bid/ask depth, depth imbalance, and microprice to `market.metrics` only
when the snapshot state is `synchronized`, the levels are valid, and the BBO is
not crossed. Other book states are quarantined rather than used as metrics.

The separate WordCount example can still be submitted with
`docker compose run --rm flink-example-submit`.

Checkpoint location:

```bash
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker volume inspect crypto-market-intelligence_flink-checkpoints
```
