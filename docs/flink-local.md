# Local Flink (Day 25)

Compose starts a Flink 1.20.1 JobManager and TaskManager. The JobManager Web UI
is exposed on port 8081. Checkpoints use the shared named
`flink-checkpoints` volume at `/opt/flink/checkpoints`. JobManager and
TaskManager have explicit CPU/memory bounds. This single-node setup is for
local development; the local filesystem checkpoint volume is not HA storage.

## Start and submit the example job (WSL Ubuntu)

```bash
docker compose config
docker compose up -d flink-jobmanager flink-taskmanager
docker compose ps
docker compose run --rm flink-example-submit
```

Open <http://localhost:8081> and confirm the submitted WordCount job appears.
The submission service uses the example streaming JAR included in the Flink
image and exits after submission.

Checkpoint location:

```bash
docker compose exec flink-jobmanager /opt/flink/bin/flink list -m localhost:8081
docker volume inspect crypto-market-intelligence_flink-checkpoints
```
