package dev.deepdive;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;

public class App {
    public static void main(String[] args) throws Exception {
        String topic = "consumer-events-" + Lab.runId();
        Lab.topic(topic, 2);
        try (var producer = Lab.producer(Map.of())) {
            for (int i = 0; i < 10; i++) Lab.send(producer, topic, "order-" + i, "created");
        }

        // region consumer-groups
        for (String service : List.of("fulfillment", "analytics")) {
            Lab.read(topic, service + "-" + Lab.runId(), 10,
                    record -> System.out.printf("%s read [%d]@%d%n", service, record.partition(), record.offset()));
        }
        // endregion

        String checkpoint = "checkpoint-" + Lab.runId();
        // region consumer-poll
        var tuning = Map.of("max.poll.records", 2, "max.poll.interval.ms", 30000,
                "session.timeout.ms", 12000, "heartbeat.interval.ms", 3000);
        try (var reader = Lab.consumer(checkpoint, tuning)) {
            reader.subscribe(List.of(topic));
            var batch = reader.poll(Duration.ofSeconds(1));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (batch.isEmpty() && System.nanoTime() < deadline) batch = reader.poll(Lab.POLL);
            if (batch.isEmpty()) throw new IllegalStateException("No records to checkpoint");
            // endregion

            // region manual-commit
            var processed = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var record : batch) {
                System.out.println("Process " + record.key());
                processed.put(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1));
            }
            reader.commitSync(processed);
            // endregion
        }

        // region consumer-lag
        try (var admin = Admin.create(Lab.config())) {
            var committed = admin.listConsumerGroupOffsets(checkpoint).partitionsToOffsetAndMetadata().get();
            var partitions = admin.describeTopics(List.of(topic)).topicNameValues().get(topic).get().partitions();
            var requests = new HashMap<TopicPartition, OffsetSpec>();
            partitions.forEach(p -> requests.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            var end = admin.listOffsets(requests).all().get();
            end.forEach((partition, latest) -> {
                var offset = committed.get(partition);
                String lag = offset == null ? "uncommitted" : Long.toString(latest.offset() - offset.offset());
                System.out.printf("%s end=%d lag=%s%n", partition, latest.offset(), lag);
            });
        }
        // endregion

        String group = "rebalance-" + Uuid.randomUuid();
        try (var one = Lab.consumer(group, tuning); var two = Lab.consumer(group, tuning);
                var three = Lab.consumer(group, tuning)) {
            // region consumer-rebalance
            var members = List.of(one, two, three);
            for (int i = 0; i < members.size(); i++) {
                int member = i + 1;
                members.get(i).subscribe(List.of(topic), new ConsumerRebalanceListener() {
                    public void onPartitionsRevoked(java.util.Collection<TopicPartition> partitions) {
                        System.out.printf("Member %d revoked %s%n", member, partitions);
                    }
                    public void onPartitionsAssigned(java.util.Collection<TopicPartition> partitions) {
                        System.out.printf("Member %d assigned %s%n", member, partitions);
                    }
                });
            }
            // endregion
            one.poll(Lab.POLL);
            var groups = 0;
            try (var admin = Admin.create(Lab.config())) {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (System.nanoTime() < deadline) {
                    members.forEach(member -> member.poll(Lab.POLL));
                    var description = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get();
                    if (description.groupState() == GroupState.STABLE && description.members().size() == 3
                            && description.members().stream().mapToInt(m -> m.assignment().topicPartitions().size()).sum() == 2) {
                        groups = (int) description.members().stream()
                                .filter(m -> m.assignment().topicPartitions().isEmpty()).count();
                        if (groups == 1) break;
                    }
                }
            }
            if (groups != 1) throw new IllegalStateException("Expected one idle member");
            System.out.println("Two partitions, three members, one member idle");
        }
    }
}
