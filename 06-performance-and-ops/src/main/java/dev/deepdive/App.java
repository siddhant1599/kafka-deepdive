package dev.deepdive;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.quota.ClientQuotaFilter;

public class App {
    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "ops-skew-" + Lab.runId();
        Lab.topic(topic, 6);
        System.out.println("Topic: " + topic);
        try (var producer = Lab.producer(Map.of("client.id", "ops-lab"))) {
            // region hot-keys
            var counts = new TreeMap<Integer, Integer>();
            for (int i = 0; i < 120; i++) {
                String key = i < 100 ? "celebrity" : "order-" + i;
                int partition = Lab.send(producer, topic, key, "shipped").partition();
                counts.merge(partition, 1, Integer::sum);
            }
            System.out.println("Records per partition: " + counts);
            // endregion

            // region client-metrics
            var watch = List.of("record-send-total", "record-error-total", "request-latency-avg", "produce-throttle-time-avg");
            producer.metrics().forEach((name, metric) -> {
                if (name.group().equals("producer-metrics") && watch.contains(name.name())) {
                    System.out.printf("%s = %s%n", name.name(), metric.metricValue());
                }
            });
            // endregion
        }
        try (var admin = Admin.create(Lab.config())) {
            // region broker-health
            var partitions = admin.describeTopics(List.of(topic)).topicNameValues().get(topic).get().partitions();
            for (var p : partitions) {
                System.out.printf("partition=%d replicas=%d isr=%d%n", p.partition(), p.replicas().size(), p.isr().size());
            }
            System.out.println("Configured client quotas: " + admin.describeClientQuotas(ClientQuotaFilter.all()).entities().get());
            // endregion
        }
    }
}
