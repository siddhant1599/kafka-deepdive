# Asynchronous pipelines, fan-out and real-time analytics

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
order API → orders[order_id] ┬─> fulfillment group → idempotent state/side effects
                            └─> analytics group → windowed aggregates
```

Use one order-event topic keyed by order ID for per-order sequencing, and different consumer groups for independent fulfillment and analytics checkpoints. Fulfillment deduplicates on a stable event ID; analytics can replay retained events and build windowed aggregates without moving fulfillment's offsets. Size partitions for sustained traffic and skew, and size retention for the longest recovery window. Approximate raw retained bytes as ingress bytes/second × retention seconds × RF before accounting for compression, segment overhead and headroom.

<!-- snippet: 08-system-design/src/main/java/dev/deepdive/App.java#order-pipeline -->

[Open App.java on GitHub (lines 14–22)](../src/main/java/dev/deepdive/App.java#L14-L22)

```java
try (var producer = Lab.producer(Map.of())) {
    Lab.send(producer, orders, "order-7", "created");
    Lab.send(producer, orders, "order-7", "paid");
    Lab.send(producer, orders, "order-9", "created");
}
for (String group : List.of("fulfillment", "analytics")) {
    Lab.read(orders, group + "-" + id, 3,
            record -> System.out.printf("%s <- %s %s%n", group, record.key(), record.value()));
}
```

<!-- /snippet -->

**Try it:** Trace a lost producer response, a hot key, a failed minimum ISR write, and duplicate fulfillment after a crash. For a six-hour analytics backlog, estimate how much processing capacity above ingress you need to catch up within your target.
