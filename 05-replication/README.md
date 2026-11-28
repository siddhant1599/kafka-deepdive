# 05 · Replication

[All projects and topics](../README.md)

Run a three-node KRaft cluster, then inspect data replicas, ISR and the metadata quorum.

Start the dedicated replication cluster from the repo root:

```sh
docker compose -f 05-replication/compose.yaml up -d --wait
export KAFKA_BOOTSTRAP=localhost:29092,localhost:29093,localhost:29094
./mvnw -pl 05-replication compile exec:java
```

Run from the repo root. This project uses its own cluster; the single-broker Compose service isn't required. Expect a topic partition leader, three replicas in ISR and an `acks=all` confirmation. The default topic is `replication-orders`.

## Leader failover and an isolated minimum-ISR rejection

1. Note the partition's printed leader ID. Stop that node (example for ID 1: `docker compose -f 05-replication/compose.yaml stop kafka-1`). Use `./mvnw -pl 05-replication compile exec:java -Dexec.args=describe` until it prints a different leader and exactly two ISR members. Allow up to 45 seconds for replica detection and election.
2. Use `./mvnw -pl 05-replication compile exec:java -Dexec.args=produce`. The two remaining in-sync replicas meet the default minimum of two; the write should succeed.
3. Set the minimum to three while keeping those two controllers and brokers running. Use a **running** service for the example (change `kafka-2` to `kafka-1` if needed). Rerun `produce`; expect a nonzero result after the delivery timeout. This isolates the write threshold from loss of controller quorum.

```sh
docker compose -f 05-replication/compose.yaml exec -T kafka-2 \
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:19092 \
  --alter --entity-type topics --entity-name replication-orders --add-config min.insync.replicas=3
```

4. Start the stopped service again (example: `docker compose -f 05-replication/compose.yaml start kafka-1`), wait for all three ISR members and retry. Use the same config command with `min.insync.replicas=2` to reset for another run. Stopping two nodes would also remove KRaft quorum and is not the same experiment.

```sh
unset KAFKA_BOOTSTRAP
docker compose -f 05-replication/compose.yaml down -v
```

## Concept notes

- [Replication factor and leader failover](docs/replication.md)
- [ISR, minimum ISR and write rejection](docs/in-sync-replicas.md)
- [KRaft controller quorum vs. ZooKeeper](docs/kraft.md)
