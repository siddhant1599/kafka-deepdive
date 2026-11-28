# Consumer lag and backlog diagnosis

**Level:** SDE2 · [Project lab](../README.md)

```text
partition end = 120 ; group commit = 90 ; offset backlog = 30
```

Committed lag is the partition's end offset minus the group's committed offset; an uncommitted partition needs an explicit baseline, not a fabricated zero. Offset gaps, compaction and transaction markers mean this is not always a literal record count or age. Compare per-partition lag with input rate, processing rate, rebalance activity and event age. One rising partition hints at a hot key; all rising partitions may indicate an undersized or stalled downstream.

<!-- snippet: 03-consumers/src/main/java/dev/deepdive/App.java#consumer-lag -->

[Open App.java on GitHub (lines 54–65)](../src/main/java/dev/deepdive/App.java#L54-L65)

```java
try (var admin = Admin.create(Lab.config())) {
    var committed = admin.listConsumerGroupOffsets(checkpoint).partitionsToOffsetAndMetadata().get();
    var partitions = admin.describeTopics(List.of(topic)).topicNameValues().get(topic).get().partitions();
    var requests = new HashMap<TopicPartition, OffsetSpec>();
    partitions.forEach(p -> requests.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
    var end = admin.listOffsets(requests).all().get();
    end.forEach((partition, latest) -> {
        var offset = committed.get(partition);
        String lag = offset == null ? "uncommitted" : Long.toString(latest.offset() - offset.offset());
        System.out.printf("%s end=%d lag=%s%n", partition, latest.offset(), lag);
    });
}
```

<!-- /snippet -->

**Try it:** At 2,000 incoming events/s and 2,500 processed/s, divide the backlog by 500 to estimate catch-up time.
