# Durable append-only log and broker flow

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
producer ──send──> broker: orders[0] [0:created][1:paid] ──fetch──> consumer
```

A broker stores topic partitions as append-only logs; a topic is the named stream and an offset is a position in one partition. A producer appends an event to the partition leader. Consumers fetch by position without removing the record, so independent readers can each see it. Durability still depends on replication and acknowledgment settings; this single-broker lab illustrates the log, not broker-loss tolerance.

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#append-log -->

[Open App.java on GitHub (lines 18–19)](../src/main/java/dev/deepdive/App.java#L18-L19)

```java
var first = Lab.send(producer, events, "order-7", "created");
System.out.printf("Appended %s[%d]@%d%n", first.topic(), first.partition(), first.offset());
```

<!-- /snippet -->

**Try it:** Find the matching partition and offset in the producer and consumer output.
