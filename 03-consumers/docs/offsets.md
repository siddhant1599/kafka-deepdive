# Offsets, commits and restart position

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
process offset 12 successfully → commit 13 → restart fetches from 13
```

A consumer's local position advances on poll; its committed offset is the durable group checkpoint used when ownership resumes. On successful synchronous processing, commit the next offset per partition, not the last processed offset. Auto-commit moves progress periodically based on positions returned to the app; it cannot see whether downstream work succeeded. Offset reset applies when the group has no valid committed offset, not on every restart.

<!-- snippet: 03-consumers/src/main/java/dev/deepdive/App.java#manual-commit -->

[Open App.java on GitHub (lines 43–49)](../src/main/java/dev/deepdive/App.java#L43-L49)

```java
var processed = new HashMap<TopicPartition, OffsetAndMetadata>();
for (var record : batch) {
    System.out.println("Process " + record.key());
    processed.put(new TopicPartition(record.topic(), record.partition()),
            new OffsetAndMetadata(record.offset() + 1));
}
reader.commitSync(processed);
```

<!-- /snippet -->

**Try it:** Crash after processing but before the commit: which offset is delivered next, and what must the sink tolerate?
