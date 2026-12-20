# Days 43–49 execution evidence

Copy this file for each actual run and fill it from command output. Do not
replace unknown values with estimates.

## Run metadata

- Date/time and timezone:
- Git commit:
- OS / WSL version:
- CPU / RAM / Docker resource limits:
- Compose profile command:
- Kafka / Flink / ClickHouse versions:

## Day 43: end-to-end sample

- Kafka source topic, partition, offset:
- Symbol and trade/event ID:
- RAW archive segment and manifest checksum:
- DWD row and source coordinates:
- DWS/ADS window key and values:
- API route and returned value:
- Flink job ID and final state:
- Evidence links or saved output paths:

## Day 44: reconciliation

- Command and UTC run time:
- Script exit code / `passed` value:
- RAW segment and valid trade counts:
- DWD business-key count:
- Missing, extra, or source-position mismatches:
- DWS/ADS totals comparison:
- Quality issue counts:
- Follow-up and resolution:

## Day 45: fault recovery

Add one row for each injected fault:

| Fault | Start/end UTC | Consumer lag before/peak/after | Flink job state | Recovery time | Offset gaps | Backfill required | Evidence |
|---|---|---:|---|---:|---|---|---|
| | | | | | | | |

## Day 46: online/replay/offline parity

- Symbol and half-open event-time range:
- Online snapshot update ID / best bid / best ask / top-N depth:
- Replay final update ID / best bid / best ask / top-N depth:
- Offline result values:
- Exact decimal differences:
- Result and evidence paths:

## Day 47: benchmark

- Dataset and run duration:
- Ingest events/sec and bytes/sec:
- Queue peak / capacity:
- CPU and RSS/peak RSS:
- ClickHouse query wall P50/P95 and server P50/P95:
- Rows/bytes read and table bytes on disk:
- Benchmark JSON path:
- Notes and limitations:

## Day 48: configuration/recovery

- `docker compose config -q` result:
- Profiles started/stopped:
- Service health and dependency observations:
- Restart/recovery observations:
- Resource limits confirmed:

## Day 49: handoff

- README and architecture reviewed:
- Data dictionary/schema links reviewed:
- Deploy and recovery guide reviewed:
- Test/reconciliation/fault/performance artifacts attached:
- Open issues:
