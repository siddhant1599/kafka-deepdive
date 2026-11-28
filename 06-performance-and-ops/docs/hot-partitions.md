# Hot partitions and key skew

**Level:** SDE2 · [Project lab](../README.md)

```text
celebrity ──────────> partition 4 (hot)
other order keys ───> partitions 0..5 (spread)
```

A partition key with highly uneven traffic concentrates load on one partition and its leader and consumer, so aggregate headroom can hide a bottleneck. Adding partitions helps when keys spread, not when one hot key remains intact; it may also remap existing keys. Consider a new key, explicit sharding with a sequence/reconciliation strategy, or isolating the hot workload. Splitting one key trades away its simple total ordering.

<!-- snippet: 06-performance-and-ops/src/main/java/dev/deepdive/App.java#hot-keys -->

[Open App.java on GitHub (lines 16–22)](../src/main/java/dev/deepdive/App.java#L16-L22)

```java
var counts = new TreeMap<Integer, Integer>();
for (int i = 0; i < 120; i++) {
    String key = i < 100 ? "celebrity" : "order-" + i;
    int partition = Lab.send(producer, topic, key, "shipped").partition();
    counts.merge(partition, 1, Integer::sum);
}
System.out.println("Records per partition: " + counts);
```

<!-- /snippet -->

**Try it:** Compare the hottest partition with the median. Would another consumer in the same group help that one partition?
