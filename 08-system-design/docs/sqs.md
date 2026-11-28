# Kafka vs. Amazon SQS

**Level:** SDE2 · [Project lab](../README.md)

```text
SQS: send → receive (temporarily invisible) → process → delete
Kafka: append → poll → process → commit group offset
```

Use SQS for managed task distribution when workers receive work, make it temporarily invisible, and delete it on success. A Standard queue can redeliver and can reorder; FIFO ordering is within a message group and doesn't replace idempotent effects. Unlike one retained Kafka topic with many consumer groups, SQS fan-out commonly uses SNS/EventBridge plus separate queues, and deleted messages aren't a reusable history. The Java example is a decision aid, not an AWS integration.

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

**Try it:** Would a managed work queue be simpler for one image-resize worker pool with no independent replays?
