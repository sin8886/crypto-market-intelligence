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

The separate WordCount example can still be submitted with
`docker compose run --rm flink-example-submit`.

Checkpoint location:

```bash
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker volume inspect crypto-market-intelligence_flink-checkpoints
```
