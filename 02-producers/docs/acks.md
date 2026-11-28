# Producer acknowledgments

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
acks=0: sender → broker (no reply awaited)
acks=1: sender ← leader
acks=all: sender ← leader after current ISR acknowledges
```

With acks=0 the producer doesn't wait for a broker acknowledgment; returned metadata has no valid offset. With acks=1 the leader acknowledges its local append; losing that leader before followers catch up can lose an acknowledged record. With acks=all the leader waits for the current in-sync replicas (ISR), not all configured replicas, and rejects writes below the topic's minimum ISR. The single-broker run shows the client behavior; the replication project shows the real durability difference.

<!-- snippet: 02-producers/src/main/java/dev/deepdive/App.java#producer-acks -->

[Open App.java on GitHub (lines 15–20)](../src/main/java/dev/deepdive/App.java#L15-L20)

```java
for (String acks : new String[] {"0", "1", "all"}) {
    try (var producer = Lab.producer(Map.of("acks", acks, "enable.idempotence", acks.equals("all")))) {
        var result = Lab.send(producer, topic, "order-1", "acks=" + acks);
        System.out.printf("acks=%s metadata offset=%d%n", acks, result.offset());
    }
}
```

<!-- /snippet -->

**Try it:** Explain why acks=all with a one-replica topic does not tolerate losing that broker.
