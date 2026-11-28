# KRaft controller quorum vs. ZooKeeper

**Level:** SDE2 · [Project lab](../README.md)

```text
Kafka 4.x: controllers ──Raft majority──> metadata log → brokers
legacy: Kafka controllers/brokers ↔ external ZooKeeper ensemble
```

KRaft stores Kafka metadata in a replicated Kafka controller log. A quorum majority elects a metadata leader and commits metadata changes; this is separate from partition leaders, ISR and data-log replication. Kafka 4.x removed ZooKeeper mode. The Docker lab combines broker and controller roles on three nodes; larger production deployments may isolate controller roles and failure domains.

<!-- snippet: 05-replication/compose.yaml#kraft-quorum -->

[Open compose.yaml on GitHub (lines 2–13)](../compose.yaml#L2-L13)

```yaml
x-cluster: &cluster
  CLUSTER_ID: q1Sh-9_ISia_zwGINzRvyQ
  KAFKA_PROCESS_ROLES: broker,controller
  KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
  KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
  KAFKA_LISTENERS: INTERNAL://:19092,CONTROLLER://:9093,HOST://:9092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
  KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
  KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

<!-- /snippet -->

**Try it:** Three controllers tolerate one voter outage; how is this distinct from a three-replica topic's data durability?
