# Per-partition ordering and keys

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
order-7 ──> partition A: created → paid
order-9 ──> partition ?: created   (no global ordering)
```

Kafka orders records by offset within one partition, not by event timestamp or across partitions. With the default keyed partitioner and a stable partition count, like keys go to the same partition; sequential sends in the example give the two order events monotonically increasing offsets. If multiple producers race on the same key, broker append order is not a business-causal order. Changing the partition count can remap existing keys for future writes.

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#partition-order -->

[Open App.java on GitHub (lines 22–25)](../src/main/java/dev/deepdive/App.java#L22-L25)

```java
var second = Lab.send(producer, events, "order-7", "paid");
if (first.partition() != second.partition() || first.offset() >= second.offset()) {
    throw new IllegalStateException("Expected this order's events in partition order");
}
```

<!-- /snippet -->

**Try it:** Explain why sorting by timestamps in a merged downstream stream doesn't restore Kafka's nonexistent global order.
