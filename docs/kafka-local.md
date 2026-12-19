# Local Kafka (Day 21)

Single-node Kafka runs in KRaft mode. Broker data lives in the named
`kafka-data` volume; the broker is limited to 2 GiB memory, 2 CPUs, and a
512 MiB JVM heap. The topic initializer creates the project's six market data
topics with two partitions and replication factor one. This is a local
development configuration, not a highly available production cluster. Host
clients use `localhost:9092`; Compose services use `kafka:29092`.

## Start and health check (WSL Ubuntu)

```bash
docker compose up -d kafka
docker compose ps
docker compose run --rm kafka-topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

## Verify persistence after restart

Write a marker, restart the broker, then read it back:

```bash
printf '{"check":"persisted"}\n' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic market.metrics
docker compose restart kafka
docker compose exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic market.metrics --from-beginning --max-messages 1 --timeout-ms 10000
```

The named volume remains when containers are recreated. `docker compose down -v`
deletes it and should only be used when intentionally resetting local Kafka data.
