# ISR, minimum ISR and write rejection

**Level:** SDE2 · [Project lab](../README.md)

```text
RF=3, min ISR=2 ; 3 or 2 ISR → acks=all can succeed
1 ISR → acks=all cannot meet the minimum
```

ISR is the set of replicas the leader considers caught up enough to replicate safely. With acks=all the broker waits for current ISR replication, and min.insync.replicas sets the minimum ISR required. With RF=3 and min ISR=2, one lost replica can still allow writes; another loss can prevent them. The lab's broker and controller roles are combined: stopping two containers also loses controller quorum, so use the project instructions to distinguish the failure paths.

<!-- snippet: 05-replication/src/main/java/dev/deepdive/App.java#isr-write -->

[Open App.java on GitHub (lines 27–31)](../src/main/java/dev/deepdive/App.java#L27-L31)

```java
try (var producer = Lab.producer(Map.of("acks", "all", "enable.idempotence", true,
        "request.timeout.ms", 3000, "delivery.timeout.ms", 8000))) {
    var result = Lab.send(producer, topic, "order-1", "created");
    System.out.printf("acks=all confirmed %s[%d]@%d%n", topic, result.partition(), result.offset());
}
```

<!-- /snippet -->

**Try it:** Why isn't setting acks=all without knowing topic min ISR enough to state the failure tolerance?
