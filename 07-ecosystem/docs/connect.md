# Kafka Connect sources, sinks, workers and tasks

**Level:** SDE2 · [Project lab](../README.md)

```text
file → source task ─ Kafka topic ─ sink task → another file
                   worker hosts and supervises tasks
```

A source connector defines how data enters Kafka; a sink connector reads Kafka into another system. A connector configures the integration and a worker executes and supervises tasks, which are the parallel execution units (the connector may create fewer than tasks.max). Standalone mode uses a single worker and local source offsets; distributed workers rebalance tasks and store config, offsets and status in Kafka. The runnable lab moves two lines through real source and sink tasks; file connectors are for demonstration.

<!-- snippet: 07-ecosystem/connect/source.properties#connect-source -->

[Open source.properties on GitHub (lines 2–6)](../connect/source.properties#L2-L6)

```properties
name=orders-file-source
connector.class=org.apache.kafka.connect.file.FileStreamSourceConnector
tasks.max=1
file=/tmp/connect-orders.txt
topic=ecosystem-connect-orders
```

<!-- /snippet -->

<!-- snippet: 07-ecosystem/connect/sink.properties#connect-sink -->

[Open sink.properties on GitHub (lines 2–6)](../connect/sink.properties#L2-L6)

```properties
name=orders-file-sink
connector.class=org.apache.kafka.connect.file.FileStreamSinkConnector
tasks.max=1
topics=ecosystem-connect-orders
file=/tmp/connect-orders-result.txt
```

<!-- /snippet -->

**Try it:** Follow a single line from the source file to a Kafka record to the sink file.
