# 01 · Core log

[All projects and topics](../README.md)

Append a few order events, inspect their offsets, replay them, and write a tombstone to a compacted topic.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 01-core-log compile exec:java
```

Expect two `order-7` events in the same partition with increasing offsets, a replay of that partition, and a `null` tombstone. Other keys may hash to the same partition. Compaction and retention are broker background work; this lab does not wait for cleanup.

## Concept notes

- [Durable append-only log and broker flow](docs/append-log.md)
- [Partitions and parallelism](docs/partitions.md)
- [Per-partition ordering and keys](docs/ordering.md)
- [Time/size retention and replay](docs/retention.md)
- [Log compaction and tombstones](docs/compaction.md)
