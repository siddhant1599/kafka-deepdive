package dev.deepdive;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

public class App {
    public static void main(String[] args) throws Exception {
        String id = Lab.runId();
        String input = "delivery-in-" + id;
        String output = "delivery-out-" + id;
        String retry = "delivery-retry-" + id;
        String recovered = "delivery-recovered-" + id;
        String dead = "delivery-dlq-" + id;
        for (String topic : List.of(input, output, retry, recovered, dead)) Lab.topic(topic, 1);
        try (var producer = Lab.producer(Map.of())) {
            Lab.send(producer, input, "event-1", "valid");
            Lab.send(producer, input, "event-2", "poison");
            Lab.send(producer, input, "event-3", "transient");
        }

        // region commit-order
        var lost = processFirst(input, "at-most-" + id, true, true, event -> {});
        var afterLoss = processFirst(input, "at-most-" + id, true, false, event -> {});
        var firstAttempt = processFirst(input, "at-least-" + id, false, true, System.out::println);
        var redelivery = processFirst(input, "at-least-" + id, false, false, System.out::println);
        // endregion
        if (!lost.equals("event-1") || !afterLoss.equals("event-2") || !firstAttempt.equals(redelivery)) {
            throw new IllegalStateException("Unexpected replay after simulated crashes");
        }
        System.out.printf("After crash: at-most-once skipped %s; at-least-once redelivered %s%n", lost, redelivery);

        try (var sink = new DeduplicatingSink(id)) {
            sink.apply(firstAttempt);
            sink.apply(redelivery);
            if (sink.effects() != 1) throw new IllegalStateException("Expected one database side effect");
            System.out.println("Duplicate delivery applied one database side effect");
        }

        try (var consumer = Lab.consumer("eos-" + id, Map.of("isolation.level", "read_committed"));
                var producer = Lab.producer(Map.of("transactional.id", "eos-" + id))) {
            consumer.subscribe(List.of(input));
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(output, "discarded", "aborted")).get();
            producer.abortTransaction();

            var processed = new java.util.concurrent.atomic.AtomicInteger();
            Lab.awaitCount("transactional input", 3, processed::get, () -> {
                var records = consumer.poll(Lab.POLL);
                if (records.isEmpty()) return;
                // region kafka-transaction
                producer.beginTransaction();
                try {
                    var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var record : records) {
                        String destination = record.value().equals("valid") ? output : retry;
                        producer.send(new ProducerRecord<>(destination, record.key(), record.value()));
                        offsets.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                    }
                    producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
                    producer.commitTransaction();
                    processed.addAndGet(records.count());
                } catch (RuntimeException failure) {
                    try { producer.abortTransaction(); } catch (RuntimeException abort) { failure.addSuppressed(abort); }
                    throw failure; // Restart from committed offsets; this consumer's position already advanced.
                }
                // endregion
            });
        }
        var visible = new ArrayList<String>();
        try (var reader = Lab.consumer("read-committed-" + id, Map.of("isolation.level", "read_committed"))) {
            reader.subscribe(List.of(output));
            Lab.awaitCount(output, 1, visible::size,
                    () -> reader.poll(Lab.POLL).forEach(record -> visible.add(record.value())));
        }
        if (!visible.equals(List.of("valid"))) throw new IllegalStateException("An aborted write became visible");
        System.out.println("read_committed output: " + visible);

        // region retry-dlq
        try (var producer = Lab.producer(Map.of())) {
            Lab.read(retry, "retry-worker-" + id, 2, record -> {
                boolean permanent = record.value().equals("poison");
                var result = new ProducerRecord<>(permanent ? dead : recovered, record.key(), record.value());
                if (permanent) result.headers().add("reason",
                        "permanent-validation-error".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                try {
                    producer.send(result).get();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                } catch (java.util.concurrent.ExecutionException failure) {
                    throw new IllegalStateException(failure.getCause());
                }
            });
        }
        // endregion
        Lab.read(dead, "dlq-reader-" + id, 1, record -> System.out.println("DLQ: " + record.key()));
        Lab.read(recovered, "recovered-reader-" + id, 1, record -> System.out.println("Retry succeeded: " + record.key()));
    }

    static String processFirst(String topic, String group, boolean commitFirst, boolean simulateCrash,
            java.util.function.Consumer<String> handle) {
        try (KafkaConsumer<String, String> reader = Lab.consumer(group, Map.of("max.poll.records", 1))) {
            reader.subscribe(List.of(topic));
            var result = new ArrayList<String>();
            Lab.awaitCount(topic, 1, result::size, () -> reader.poll(Lab.POLL).forEach(record -> {
                var offsets = Map.of(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1));
                if (commitFirst) reader.commitSync(offsets);
                if (!(commitFirst && simulateCrash)) handle.accept(record.key());
                if (!commitFirst && !simulateCrash) reader.commitSync(offsets);
                result.add(record.key());
            }));
            return result.get(0);
        }
    }
}
