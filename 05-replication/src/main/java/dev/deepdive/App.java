package dev.deepdive;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;

public class App {
    public static void main(String[] args) throws Exception {
        String action = args.length > 0 ? args[0] : "seed";
        String topic = args.length > 1 ? args[1] : "replication-orders";
        switch (action) {
            case "seed" -> {
                // region replication-factor
                Lab.topic(topic, 1, 3, Map.of("min.insync.replicas", "2", "unclean.leader.election.enable", "false"));
                describe(topic);
                // endregion
                produce(topic);
            }
            case "describe" -> describe(topic);
            case "produce" -> produce(topic);
            default -> throw new IllegalArgumentException("Use seed, describe, or produce [topic]");
        }
    }

    static void produce(String topic) throws Exception {
        // region isr-write
        try (var producer = Lab.producer(Map.of("acks", "all", "enable.idempotence", true,
                "request.timeout.ms", 3000, "delivery.timeout.ms", 8000))) {
            var result = Lab.send(producer, topic, "order-1", "created");
            System.out.printf("acks=all confirmed %s[%d]@%d%n", topic, result.partition(), result.offset());
        }
        // endregion
    }

    static void describe(String topic) throws Exception {
        try (var admin = Admin.create(Lab.config())) {
            // region leader-inspection
            var partitions = admin.describeTopics(List.of(topic)).topicNameValues().get(topic).get().partitions();
            for (var partition : partitions) {
                System.out.printf("[%d] leader=%d replicas=%s ISR=%s%n", partition.partition(),
                        partition.leader() == null ? -1 : partition.leader().id(),
                        partition.replicas().stream().map(node -> node.id()).toList(),
                        partition.isr().stream().map(node -> node.id()).toList());
            }
            // endregion
            var quorum = admin.describeMetadataQuorum().quorumInfo().get();
            System.out.printf("KRaft metadata leader=%d voters=%s%n", quorum.leaderId(), quorum.voters());
        }
    }
}
