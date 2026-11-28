# Replication factor and leader failover

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
producer → partition leader ──replicates──> follower A / follower B
leader lost → eligible in-sync follower becomes leader
```

Replication factor is the number of copies of a partition, including its leader. Clients normally write to the leader; followers fetch from it and may be elected after failure if eligible. Leader changes can interrupt requests; bootstrap addresses are discovery seeds, not fixed leader addresses. The lab uses three copies and disables unclean election so availability can be sacrificed rather than electing a known out-of-sync replica.

<!-- snippet: 05-replication/src/main/java/dev/deepdive/App.java#replication-factor -->

[Open App.java on GitHub (lines 14–15)](../src/main/java/dev/deepdive/App.java#L14-L15)

```java
Lab.topic(topic, 1, 3, Map.of("min.insync.replicas", "2", "unclean.leader.election.enable", "false"));
describe(topic);
```

<!-- /snippet -->

**Try it:** Use the lab instructions to stop the printed leader and verify another in-sync replica is elected.
