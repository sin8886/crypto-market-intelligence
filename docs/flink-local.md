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

## Event time and late records (Day 27, Day 35 correction horizon)

The job uses Binance's `E` field as event time and emits watermarks with five
seconds of bounded out-of-order tolerance. Kafka partitions with no records for
one second are marked idle so they do not hold back the shared watermark. Valid
records keep the source fields and add `exchange_event_time` (UTC ISO-8601) and
`received_at` (UTC ISO-8601, when Flink processes the record). A trade behind
the watermark is accepted while its 10-second event-time window is inside the
60-second allowed-lateness period. Each late firing emits the corrected full
window with an increasing `window_revision`. After window cleanup the trade is
sent to `market.quarantine.raw` with `reason_code=LATE_EVENT` and
`error=OUTSIDE_CORRECTION_HORIZON`. Non-trade late events remain quarantined.
Invalid records use a neutral timestamp and do not advance the watermark.

To verify correction behavior, send an in-order trade to an event-time window,
advance the watermark, then send another trade for that same 10-second window
within 60 seconds of cleanup. Check that `market.trade.aggregate` contains a
higher revision and corrected quantities for that window. A trade sent after
cleanup should appear in quarantine with `OUTSIDE_CORRECTION_HORIZON`. A normal
in-order event appears in `market.events.valid` with distinct
`exchange_event_time` and `received_at` fields.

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

## Checkpoint recovery and runtime monitoring (Day 30)

The job checkpoints every 10 seconds in exactly-once mode, with a 60-second
timeout, a 5-second minimum pause, and up to three tolerated checkpoint
failures. Successful checkpoints are externalized and retained when a job is
cancelled. Flink retries failed tasks up to 20 times with a 5-second delay so
the local TaskManager can re-register after a container restart.
The checkpoint volume stores Kafka source offsets, 24-hour trade-dedup state,
window accumulators, and the event-time/processing-time CVD state.

All Kafka sinks use exactly-once transactions with distinct transactional ID
prefixes. Their 10-minute producer transaction timeout is below Kafka's
default 15-minute broker maximum and leaves ample time for the 10-second
checkpoint interval. Read output topics with Kafka consumers using
`--isolation-level read_committed` so uncommitted or aborted records are hidden.
The guarantee is source offsets and Flink state restored from the same
completed checkpoint plus transactional Kafka sinks. This local Compose setup
does not provide JobManager high availability; the recovery exercise below
restarts a TaskManager while the JobManager stays up.

For a recovery check, submit a unique valid trade and wait at least 15 seconds
for a completed checkpoint. Restart the TaskManager, confirm the job returns
to `RUNNING`, then send the same trade ID with a fresh event time. It should be
quarantined as `DUPLICATE_TRADE`, showing that keyed state was restored. Check
completed/failed checkpoints and backpressure in the Flink job dashboard.
Custom counters `late_events`, `invalid_events`, and `duplicate_trades` are
available in task metrics.

```bash
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker compose restart flink-taskmanager
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker compose exec flink-jobmanager find /opt/flink/checkpoints -maxdepth 4 -type f
```

The separate WordCount example can still be submitted with
`docker compose run --rm flink-example-submit`.

Checkpoint location:

```bash
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker volume inspect crypto-market-intelligence_flink-checkpoints
```
