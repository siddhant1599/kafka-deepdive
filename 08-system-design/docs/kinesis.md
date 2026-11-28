# Kafka/MSK vs. Kinesis Data Streams

**Level:** SDE2 · [Project lab](../README.md)

```text
Kafka/MSK: record key → partition → Kafka consumer group
Kinesis: partition key → shard → Kinesis consumer/checkpoint
```

Both are retained streams with ordering scoped to a partition/shard, not global ordering. Amazon MSK provides managed Kafka infrastructure and Kafka client/protocol compatibility. Kinesis uses AWS APIs, partition keys and shards; choose on-demand or provisioned capacity and consider shard throughput, consumer limits and the AWS integration model. Key skew can hurt either. Choose by ecosystem, portability, operating overhead, quotas and cost, rather than treating the APIs as interchangeable.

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

**Try it:** Where is a Kinesis consumer's checkpoint managed, and what must a Kafka-to-Kinesis migration change?
