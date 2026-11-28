# Batching, compression and trade-offs

**Level:** SDE2 · [Project lab](../README.md)

```text
async sends → per-partition accumulator → compressed batch → broker
```

The producer accumulates records per partition. Increasing batch.size or linger.ms can improve request amortization and compression, but linger can add latency at low load and more buffered data consumes memory. Compression is applied per batch, reducing wire/storage bytes at a CPU cost. Awaiting every send inside the production loop limits accumulation; the example submits the records before waiting for results.

<!-- snippet: 02-producers/src/main/java/dev/deepdive/App.java#producer-batches -->

[Open App.java on GitHub (lines 38–45)](../src/main/java/dev/deepdive/App.java#L38-L45)

```java
var batching = Map.of("linger.ms", 30, "batch.size", 32768, "compression.type", "lz4");
try (var producer = Lab.producer(batching)) {
    var pending = new ArrayList<Future<RecordMetadata>>();
    for (int i = 0; i < 100; i++) {
        pending.add(producer.send(new ProducerRecord<>(topic, "order-7", "sample-".repeat(64) + i)));
    }
    for (var result : pending) result.get();
}
```

<!-- /snippet -->

**Try it:** Vary linger and compression under a fixed load; compare latency percentiles, batch size and bytes sent rather than this lab's wall time.
