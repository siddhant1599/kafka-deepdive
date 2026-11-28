# Retries, ambiguous timeouts and idempotent writes

**Level:** SDE2 · [Project lab](../README.md)

```text
send → broker appends → acknowledgment lost
retry with same producer sequence → broker detects duplicate
```

A timeout doesn't prove an append failed: a broker may have stored the record before the response disappeared. Idempotent production deduplicates client retries within the producer session using producer identity/epoch and per-partition sequence numbers. It requires acks=all, positive retries, and at most five in-flight requests per connection; the delivery timeout bounds reattempts. A new app-level send of the same business event is still a new record, so carry an event ID for end-to-end deduplication.

<!-- snippet: 02-producers/src/main/java/dev/deepdive/App.java#producer-retries -->

[Open App.java on GitHub (lines 24–25)](../src/main/java/dev/deepdive/App.java#L24-L25)

```java
var reliable = Map.of("enable.idempotence", true, "acks", "all", "retries", Integer.MAX_VALUE,
        "max.in.flight.requests.per.connection", 5, "delivery.timeout.ms", 15000);
```

<!-- /snippet -->

**Try it:** What would you return to an API caller when the original send's result is unknown?
