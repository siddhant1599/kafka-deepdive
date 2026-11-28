package dev.deepdive;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;

public class App {
    public static void main(String[] args) throws Exception {
        String events = "core-events-" + Lab.runId();
        // region partition-count
        Lab.topic(events, 3, 1, Map.of("cleanup.policy", "delete",
                "retention.ms", "3600000", "retention.bytes", "10485760"));
        // endregion
        int selected;
        try (var producer = Lab.producer(Map.of())) {
            // region append-log
            var first = Lab.send(producer, events, "order-7", "created");
            System.out.printf("Appended %s[%d]@%d%n", first.topic(), first.partition(), first.offset());
            // endregion
            // region partition-order
            var second = Lab.send(producer, events, "order-7", "paid");
            if (first.partition() != second.partition() || first.offset() >= second.offset()) {
                throw new IllegalStateException("Expected this order's events in partition order");
            }
            // endregion
            Lab.send(producer, events, "order-9", "created");
            selected = first.partition();
        }
        Lab.read(events, "core-reader-" + Lab.runId(), 3,
                record -> System.out.printf("Read [%d]@%d %s %s%n",
                        record.partition(), record.offset(), record.key(), record.value()));

        // region replay-log
        try (var reader = Lab.consumer("manual-replay-" + Lab.runId(), Map.of())) {
            var partition = new TopicPartition(events, selected);
            reader.assign(List.of(partition));
            reader.seekToBeginning(List.of(partition));
            var replay = new ArrayList<String>();
            Lab.awaitCount("replay", 2, replay::size,
                    () -> reader.poll(Lab.POLL).forEach(record -> replay.add(record.value())));
            System.out.println("Replay from partition start: " + replay);
        }
        // endregion

        String compacted = "core-compacted-" + Lab.runId();
        // region compaction
        Lab.topic(compacted, 1, 1, Map.of("cleanup.policy", "compact", "delete.retention.ms", "86400000"));
        try (var producer = Lab.producer(Map.of())) {
            Lab.send(producer, compacted, "order-7", "created");
            Lab.send(producer, compacted, "order-7", "paid");
            Lab.send(producer, compacted, "order-7", null);
        }
        // endregion
        Lab.read(compacted, "core-state-" + Lab.runId(), 3,
                record -> System.out.printf("Before cleanup: %s -> %s%n", record.key(), record.value()));
    }
}
