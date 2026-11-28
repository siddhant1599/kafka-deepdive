# 08 · System design

[All projects and topics](../README.md)

Run a small order-events pipeline, then reason about when another broker is simpler.

With the [local Kafka broker](../README.md) running, run from the repo root:

```sh
./mvnw -pl 08-system-design compile exec:java
```

Fulfillment and analytics independently see the same three order events. The other broker cases are decision examples, not RabbitMQ or AWS clients. Read the pipeline topic for a failure-and-capacity interview drill.

## A quick broker choice

| Default consideration | Candidate | Inspect before committing |
| --- | --- | --- |
| Retained history and independent replay | Kafka or Amazon MSK | Partition key, backlog and retention cost |
| Broker-side routing and queue delivery | RabbitMQ | Exchange topology and redelivery |
| Managed worker handoff | Amazon SQS | Visibility timeout, retries and FIFO needs |
| AWS-native retained event stream | Kinesis Data Streams | Partition-key skew, shards and consumer model |

## Concept notes

- [Asynchronous pipelines, fan-out and real-time analytics](docs/pipeline.md)
- [Kafka vs. RabbitMQ](docs/rabbitmq.md)
- [Kafka vs. Amazon SQS](docs/sqs.md)
- [Kafka/MSK vs. Kinesis Data Streams](docs/kinesis.md)
