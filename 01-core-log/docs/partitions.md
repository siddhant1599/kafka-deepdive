# Partitions and parallelism

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
orders ┬─ partition 0 ──> worker A
       ├─ partition 1 ──> worker B
       └─ partition 2 ──> worker C
```

A topic is split into partitions, each its own independent ordered log and unit of producer/consumer parallelism. Different partition leaders can be placed on different brokers. A classic group can assign one consumer to several partitions, but cannot assign the same partition to two active consumers. More partitions increase potential parallelism, not the throughput of one hot key.

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#partition-count -->

[Open App.java on GitHub (lines 12–13)](../src/main/java/dev/deepdive/App.java#L12-L13)

```java
Lab.topic(events, 3, 1, Map.of("cleanup.policy", "delete",
        "retention.ms", "3600000", "retention.bytes", "10485760"));
```

<!-- /snippet -->

**Try it:** The lab creates three partitions; add a fourth consumer to a group and explain why it may sit idle.
