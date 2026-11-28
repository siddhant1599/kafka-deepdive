# Record keys and partitioner behavior

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
keyed   → hash(serialized key) → stable partition with fixed partition count
unkeyed → producer-selected partition → often sticks for a batch
```

With the default Java producer partitioner, Kafka uses the serialized key to choose a partition when a key is supplied and key partitioning is enabled. If a partition is explicitly set, that choice wins. Without a key, the default producer can stick to a partition long enough to build batches; don't assume strict round-robin on each record. Pick a key for the ordering actually required.

<!-- snippet: 02-producers/src/main/java/dev/deepdive/App.java#producer-keys -->

[Open App.java on GitHub (lines 29–33)](../src/main/java/dev/deepdive/App.java#L29-L33)

```java
var a = Lab.send(producer, topic, "order-7", "created");
var b = Lab.send(producer, topic, "order-7", "paid");
var unkeyed = Lab.send(producer, topic, null, "unkeyed");
if (a.partition() != b.partition()) throw new IllegalStateException("Key moved partitions");
System.out.printf("keyed=%d,%d; unkeyed=%d%n", a.partition(), b.partition(), unkeyed.partition());
```

<!-- /snippet -->

**Try it:** Run twice and compare both keyed records, not the chosen partition for the unkeyed record.
