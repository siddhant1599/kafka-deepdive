# 02 · Producers

[All projects and topics](../README.md)

Compare acknowledgments, inspect keyed metadata, and send an asynchronous compressed batch.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 02-producers compile exec:java
```

Expect `acks=0` metadata to have offset `-1`, positive acknowledgments to show valid offsets, and the two identical keys to share a partition. The retry settings illustrate ambiguity handling; this single-broker lab does not simulate a lost acknowledgment or measure performance.

## Concept notes

- [Record keys and partitioner behavior](docs/partitioner.md)
- [Producer acknowledgments](docs/acks.md)
- [Retries, ambiguous timeouts and idempotent writes](docs/retries.md)
- [Batching, compression and trade-offs](docs/batching.md)
