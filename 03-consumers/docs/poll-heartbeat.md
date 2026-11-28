# Poll loop, heartbeats and timeouts

**Level:** SDE2 · [Project lab](../README.md)

```text
client poll → fetch batch → app processes → poll again
heartbeat thread ── liveness ──> group coordinator
```

The consumer pulls records through poll. For the classic group protocol, heartbeats detect a dead or unreachable member via session.timeout.ms, while max.poll.interval.ms limits how long application processing may keep the consumer away from poll. A healthy heartbeat isn't enough if the application stops polling. Tune batch size and processing deadlines together; prefer bounded or offloaded processing with pause/resume and safe per-partition commits over unbounded waits.

<!-- snippet: 03-consumers/src/main/java/dev/deepdive/App.java#consumer-poll -->

[Open App.java on GitHub (lines 32–39)](../src/main/java/dev/deepdive/App.java#L32-L39)

```java
var tuning = Map.of("max.poll.records", 2, "max.poll.interval.ms", 30000,
        "session.timeout.ms", 12000, "heartbeat.interval.ms", 3000);
try (var reader = Lab.consumer(checkpoint, tuning)) {
    reader.subscribe(List.of(topic));
    var batch = reader.poll(Duration.ofSeconds(1));
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (batch.isEmpty() && System.nanoTime() < deadline) batch = reader.poll(Lab.POLL);
    if (batch.isEmpty()) throw new IllegalStateException("No records to checkpoint");
```

<!-- /snippet -->

**Try it:** Explain why independently raising the session timeout does not fix a slow poll loop.
