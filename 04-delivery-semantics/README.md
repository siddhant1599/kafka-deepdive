# 04 · Delivery semantics

[All projects and topics](../README.md)

Simulate crashes at different commit points, abort a Kafka transaction, and route a poison record to a dead-letter topic.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 04-delivery-semantics compile exec:java
```

Expect a skipped event after commit-first, a duplicate after effect-first, and one side effect in the H2 database despite two deliveries. Only the committed `valid` record appears in the transactional output; `event-2` goes to the DLQ and `event-3` succeeds on retry.

## Concept notes

- [At-most-once and at-least-once delivery](docs/commit-order.md)
- [Kafka transactions and exactly-once boundaries](docs/exactly-once.md)
- [Idempotent consumption and duplicate side effects](docs/idempotency.md)
- [Poison messages, retry topics and dead-letter queues](docs/retries-dlq.md)
