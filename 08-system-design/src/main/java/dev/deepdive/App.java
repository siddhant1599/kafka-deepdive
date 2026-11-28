package dev.deepdive;

import java.util.List;
import java.util.Map;

public class App {
    enum Requirement { RETAINED_LOG, FLEXIBLE_ROUTING, MANAGED_WORK_QUEUE, AWS_SHARD_STREAM }

    public static void main(String[] args) throws Exception {
        String id = Lab.runId();
        String orders = "design-orders-" + id;
        Lab.topic(orders, 3);
        // region order-pipeline
        try (var producer = Lab.producer(Map.of())) {
            Lab.send(producer, orders, "order-7", "created");
            Lab.send(producer, orders, "order-7", "paid");
            Lab.send(producer, orders, "order-9", "created");
        }
        for (String group : List.of("fulfillment", "analytics")) {
            Lab.read(orders, group + "-" + id, 3,
                    record -> System.out.printf("%s <- %s %s%n", group, record.key(), record.value()));
        }
        // endregion
        for (var need : Requirement.values()) System.out.printf("%s -> %s%n", need, startingPoint(need));
    }

    // region broker-choices
    static String startingPoint(Requirement need) {
        return switch (need) {
            case RETAINED_LOG -> "Kafka: replay and independent consumer groups";
            case FLEXIBLE_ROUTING -> "RabbitMQ: exchange and binding routing";
            case MANAGED_WORK_QUEUE -> "SQS: managed queues and visibility timeouts";
            case AWS_SHARD_STREAM -> "Kinesis Data Streams: AWS-native retained stream";
        };
    }
    // endregion
}
