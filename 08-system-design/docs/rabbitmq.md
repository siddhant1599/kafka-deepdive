# Kafka vs. RabbitMQ

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
Kafka    producer → retained partitions → groups replay independently
RabbitMQ producer → exchange → bindings → queues → workers ack
```

Choose Kafka when consumers need a replayable event history and independent group progress. Classic RabbitMQ queue workflows route with exchanges and bindings, then acknowledge individual queue deliveries; this can fit work distribution and flexible routing. RabbitMQ Streams are a distinct retained-stream feature, so the comparison is with standard queue workflows, not every RabbitMQ mode. Neither broker removes the need for idempotency at external sinks.

<!-- snippet: 08-system-design/src/main/java/dev/deepdive/App.java#broker-choices -->

[Open App.java on GitHub (lines 28–35)](../src/main/java/dev/deepdive/App.java#L28-L35)

```java
static String startingPoint(Requirement need) {
    return switch (need) {
        case RETAINED_LOG -> "Kafka: replay and independent consumer groups";
        case FLEXIBLE_ROUTING -> "RabbitMQ: exchange and binding routing";
        case MANAGED_WORK_QUEUE -> "SQS: managed queues and visibility timeouts";
        case AWS_SHARD_STREAM -> "Kinesis Data Streams: AWS-native retained stream";
    };
}
```

<!-- /snippet -->

**Try it:** Pick a starting point for routing priority-tagged work versus recomputing a month of reports.
