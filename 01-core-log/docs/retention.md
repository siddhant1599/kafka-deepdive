# Time/size retention and replay

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
append ──> [old eligible segment][new active segment] ──> fetch
                 delete by policy, not by reads
```

With delete cleanup, topics can have both time and size thresholds; size is per partition, and cleanup deletes eligible segments rather than expiring individual records at the exact threshold. Readers advance their own position; a fresh group with earliest reset or an explicit seek can read retained records again. Earliest means the first still-retained offset, not necessarily zero.

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#partition-count -->

[Open App.java on GitHub (lines 12–13)](../src/main/java/dev/deepdive/App.java#L12-L13)

```java
Lab.topic(events, 3, 1, Map.of("cleanup.policy", "delete",
        "retention.ms", "3600000", "retention.bytes", "10485760"));
```

<!-- /snippet -->

<!-- snippet: 01-core-log/src/main/java/dev/deepdive/App.java#replay-log -->

[Open App.java on GitHub (lines 35–43)](../src/main/java/dev/deepdive/App.java#L35-L43)

```java
try (var reader = Lab.consumer("manual-replay-" + Lab.runId(), Map.of())) {
    var partition = new TopicPartition(events, selected);
    reader.assign(List.of(partition));
    reader.seekToBeginning(List.of(partition));
    var replay = new ArrayList<String>();
    Lab.awaitCount("replay", 2, replay::size,
            () -> reader.poll(Lab.POLL).forEach(record -> replay.add(record.value())));
    System.out.println("Replay from partition start: " + replay);
}
```

<!-- /snippet -->

**Try it:** Read the same retained events twice; this lab does not wait an hour for deletion.
