# Metrics, quotas and broker health

**Level:** SDE2 · [Project lab](../README.md)

```text
producer metrics + broker replica/ISR state + group lag → diagnose → alert
```

Track producer error rate, request latency, throttling and retries alongside broker disk/network pressure, offline and under-replicated partitions, ISR shrinkage and controller health. Kafka can quota byte rates and request utilization per client/user; throttling protects shared capacity but can look like unexplained latency without those metrics. The lab reads client metrics, current replicas/ISR and configured quotas without changing the cluster.

<!-- snippet: 06-performance-and-ops/src/main/java/dev/deepdive/App.java#client-metrics -->

[Open App.java on GitHub (lines 26–31)](../src/main/java/dev/deepdive/App.java#L26-L31)

```java
var watch = List.of("record-send-total", "record-error-total", "request-latency-avg", "produce-throttle-time-avg");
producer.metrics().forEach((name, metric) -> {
    if (name.group().equals("producer-metrics") && watch.contains(name.name())) {
        System.out.printf("%s = %s%n", name.name(), metric.metricValue());
    }
});
```

<!-- /snippet -->

<!-- snippet: 06-performance-and-ops/src/main/java/dev/deepdive/App.java#broker-health -->

[Open App.java on GitHub (lines 36–40)](../src/main/java/dev/deepdive/App.java#L36-L40)

```java
var partitions = admin.describeTopics(List.of(topic)).topicNameValues().get(topic).get().partitions();
for (var p : partitions) {
    System.out.printf("partition=%d replicas=%d isr=%d%n", p.partition(), p.replicas().size(), p.isr().size());
}
System.out.println("Configured client quotas: " + admin.describeClientQuotas(ClientQuotaFilter.all()).entities().get());
```

<!-- /snippet -->

**Try it:** What two metrics help you distinguish Kafka quota throttling from a consumer blocked on a database?
