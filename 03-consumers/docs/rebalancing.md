# Rebalancing and the scaling ceiling

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
2 partitions + 3 group members → 2 assigned, 1 idle
member exits → coordinator redistributes ownership
```

Classic groups rebalance when membership or subscribed partition metadata changes. Assignors choose the layout; an eager rebalance may revoke every partition, whereas cooperative assignment can move fewer partitions. When losing a partition, stop work and only checkpoint work actually completed while it was still owned. This two-partition demo shows assignment and revocation callbacks and verifies a third member is idle.

<!-- snippet: 03-consumers/src/main/java/dev/deepdive/App.java#consumer-rebalance -->

[Open App.java on GitHub (lines 72–83)](../src/main/java/dev/deepdive/App.java#L72-L83)

```java
var members = List.of(one, two, three);
for (int i = 0; i < members.size(); i++) {
    int member = i + 1;
    members.get(i).subscribe(List.of(topic), new ConsumerRebalanceListener() {
        public void onPartitionsRevoked(java.util.Collection<TopicPartition> partitions) {
            System.out.printf("Member %d revoked %s%n", member, partitions);
        }
        public void onPartitionsAssigned(java.util.Collection<TopicPartition> partitions) {
            System.out.printf("Member %d assigned %s%n", member, partitions);
        }
    });
}
```

<!-- /snippet -->

**Try it:** Distinguish a rebalance causing temporary pause from a stable group whose processing is simply slow.
