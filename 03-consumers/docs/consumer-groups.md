# Consumer groups and fan-out

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
orders[0..1] ─┬─> group fulfillment: shared work within group
              └─> group analytics: independent copy and progress
```

In a classic group, a partition is owned by at most one active group member at a time. The group assigns work across members and keeps its own committed offsets. Two independent applications need different group IDs if both must see each event; using the same group splits processing instead. The demo uses different groups and prints all records for each.

<!-- snippet: 03-consumers/src/main/java/dev/deepdive/App.java#consumer-groups -->

[Open App.java on GitHub (lines 24–27)](../src/main/java/dev/deepdive/App.java#L24-L27)

```java
for (String service : List.of("fulfillment", "analytics")) {
    Lab.read(topic, service + "-" + Lab.runId(), 10,
            record -> System.out.printf("%s read [%d]@%d%n", service, record.partition(), record.offset()));
}
```

<!-- /snippet -->

**Try it:** What would happen if fulfillment and analytics accidentally used the same group ID?
