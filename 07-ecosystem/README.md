# 07 · Ecosystem

[All projects and topics](../README.md)

Join and window purchase events with Kafka Streams and verify the database side of a transactional outbox with Spring Boot and H2.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 07-ecosystem compile exec:java
```

Expect the `books` window to reach count two and one of two order attempts to commit both its business and outbox rows. Use `-Dexec.args=streams` or `-Dexec.args=outbox` to run just one; the outbox mode does not require Kafka.

## Connect and Schema Registry

Run from the repo root. The standalone Connect demo starts a temporary worker in the Docker network, sends two file lines through Kafka, prints the sink file and removes the worker.

```sh
sh 07-ecosystem/connect-demo.sh
docker compose -f compose.yaml -f 07-ecosystem/compose.yaml --profile registry up -d --wait
python3 07-ecosystem/registry-demo.py
docker compose -f compose.yaml -f 07-ecosystem/compose.yaml --profile registry down -v
```

The last command removes the local Kafka and Registry lab data. The registry demo registers a subject and tests two Avro schema changes; it is not a serializer demo.

## Using Debezium beyond the local outbox lab

The [Debezium connector template](connect/debezium-outbox.properties) is for a Connect worker with the Debezium PostgreSQL plugin and `FileConfigProvider` configured. Use a PostgreSQL database with the [outbox schema](src/main/resources/schema.sql), logical decoding, a replication user and a matching publication on `public.outbox`. Supply the database credentials from the worker's secrets mount, and provision `outbox.event.orders` if broker auto-creation is disabled. In standalone mode, pass the connector file after the worker properties. The H2 example is a transaction lab, not a WAL or replication source. See the [Debezium outbox router reference](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html).

## Concept notes

- [Kafka Connect sources, sinks, workers and tasks](docs/connect.md)
- [Kafka Streams transforms, joins, state and windows](docs/streams.md)
- [Schema Registry and compatibility](docs/schema-registry.md)
- [CDC, Debezium and the transactional outbox](docs/cdc-outbox.md)
