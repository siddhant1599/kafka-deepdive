# Log compaction and tombstones

**Level:** SDE2 · [Project lab](../README.md)

```text
order-7: created → paid → null   ──cleaner──> key removed (eventually)
```

Compaction retains the latest value for a key, not a complete per-key audit trail. A null value with a non-null key is a tombstone; it tells rebuilding readers to remove that key and can itself be discarded after the tombstone retention period. Cleaning is asynchronous and preserves the offsets of surviving records; gaps and old versions are normal. Combine compact and delete policies only if you also want time/size-based removal.

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#compaction -->

[Open App.java on GitHub (lines 48–53)](../src/main/java/dev/deepdive/App.java#L48-L53)

```java
Lab.topic(compacted, 1, 1, Map.of("cleanup.policy", "compact", "delete.retention.ms", "86400000"));
try (var producer = Lab.producer(Map.of())) {
    Lab.send(producer, compacted, "order-7", "created");
    Lab.send(producer, compacted, "order-7", "paid");
    Lab.send(producer, compacted, "order-7", null);
}
```

<!-- /snippet -->

**Try it:** The lab prints the tombstone before cleanup; it does not assert when Kafka compacts the log.
