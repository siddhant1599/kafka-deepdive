# Poison messages, retry topics and dead-letter queues

**Level:** SDE2 · [Project lab](../README.md)

```text
input → retry topic → worker ─┬─> success
                             └─> permanent/capped failures → DLQ
```

Classify errors: send transient failures through delayed, bounded retries with backoff; send permanently invalid or exhausted events to a DLQ with the original ID, origin and a safe error reason. A poison record must not wedge its partition indefinitely. Moving work to a retry topic may reorder later events for the same key; decide whether that is acceptable. The demo's retry worker recovers one simulated transient failure and sends a poison record to the DLQ. It shows routing, not durable retry checkpoints or delay scheduling.

<!-- snippet: 04-delivery-semantics/src/main/java/dev/deepdive/App.java#retry-dlq -->

[Open App.java on GitHub (lines 87–102)](../src/main/java/dev/deepdive/App.java#L87-L102)

```java
try (var producer = Lab.producer(Map.of())) {
    Lab.read(retry, "retry-worker-" + id, 2, record -> {
        boolean permanent = record.value().equals("poison");
        var result = new ProducerRecord<>(permanent ? dead : recovered, record.key(), record.value());
        if (permanent) result.headers().add("reason",
                "permanent-validation-error".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        try {
            producer.send(result).get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        } catch (java.util.concurrent.ExecutionException failure) {
            throw new IllegalStateException(failure.getCause());
        }
    });
}
```

<!-- /snippet -->

**Try it:** Explain how you would alert on DLQ growth and replay without doubling a real-world effect.
