# Crypto Market Intelligence

Local Spot market data platform for Binance. It collects public market streams,
keeps immutable Kafka/JSONL RAW data, builds order books and Flink event-time
analytics, writes DWD/DWS/ADS into ClickHouse, and serves read-only HTTP and
WebSocket views.

## Architecture

```mermaid
flowchart LR
  Binance[Binance Spot WS + REST] --> Collector[Market collector]
  Collector --> Kafka[(Kafka RAW topics)]
  Kafka --> Flink[Flink validation + event-time windows]
  Kafka --> Archive[RAW archive + Parquet DWD]
  Kafka --> DWD[ClickHouse DWD consumer]
  Binance --> Book[Snapshot synchronizer + book publisher]
  Flink --> Analytics[ClickHouse DWS/ADS consumer]
  Flink --> Kafka
  Book --> Kafka
  Kafka --> Analytics
  DWD --> CH[(ClickHouse)]
  Analytics --> CH
  CH --> API[Market API]
  Archive --> API
  API --> UI[React dashboard]
```

The end-to-end service roles, verification, fault recovery, and performance
capture procedure are in [the operations runbook](docs/operations-runbook.md).
Use the [Days 43–49 evidence template](docs/day43-49-evidence-template.md) to
record actual run outputs without estimating measurements.
The ClickHouse layer schemas are documented in
[the data model](docs/clickhouse-data-model.md), and the public API in
[the API guide](docs/market-api.md).

## Quick start (WSL Ubuntu)

Start the default local dependencies and create the Kafka topics:

```bash
docker compose up -d kafka clickhouse
docker compose run --rm kafka-topics
```

Start the application services. Compose builds the local Python image and
launches the collector, order-book publisher, raw archive, DWD and analytics
consumers, and API. Flink is a separately profiled service because its market
job is submitted as a JAR:

```bash
docker compose --profile pipeline --profile flink up -d --build
```

Build and submit the market validation/window job:

```bash
mvn -f flink-job/pom.xml -Dmaven.repo.local=/tmp/crypto-m2 -DskipTests clean package
docker cp flink-job/target/market-validation-job-1.0.0.jar "$(docker compose ps -q flink-jobmanager):/tmp/market-validation-job.jar"
docker compose exec flink-jobmanager /opt/flink/bin/flink run -d -m flink-jobmanager:8081 /tmp/market-validation-job.jar --brokers kafka:29092
```

Open the API at <http://localhost:8000/docs>, the Flink dashboard at
<http://localhost:8081>, and the Vite dashboard at <http://localhost:5173>.
For the frontend, use a separate WSL terminal:

```bash
cd frontend
npm install
npm run dev
```

Use `docker compose --profile pipeline down` to stop application services and
`docker compose down` to stop the default dependencies too. Named Kafka,
ClickHouse, archive, DWD, and checkpoint volumes retain their local data.

## Tests and quality checks

```bash
PYTHONPATH=src pytest
ruff check src tests scripts
```

The pipeline reconciliation, load benchmark, and fault-injection commands are
listed in [the operations runbook](docs/operations-runbook.md). Measurements
must be generated on the target machine; this repository does not claim
hardware-independent throughput targets.
