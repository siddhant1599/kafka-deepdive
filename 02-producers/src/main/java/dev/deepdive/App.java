package dev.deepdive;

import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

public class App {
    public static void main(String[] args) throws Exception {
        String topic = "producer-events-" + Lab.runId();
        Lab.topic(topic, 4);

        // region producer-acks
        for (String acks : new String[] {"0", "1", "all"}) {
            try (var producer = Lab.producer(Map.of("acks", acks, "enable.idempotence", acks.equals("all")))) {
                var result = Lab.send(producer, topic, "order-1", "acks=" + acks);
                System.out.printf("acks=%s metadata offset=%d%n", acks, result.offset());
            }
        }
        // endregion

        // region producer-retries
        var reliable = Map.of("enable.idempotence", true, "acks", "all", "retries", Integer.MAX_VALUE,
                "max.in.flight.requests.per.connection", 5, "delivery.timeout.ms", 15000);
        // endregion
        try (var producer = Lab.producer(reliable)) {
            // region producer-keys
            var a = Lab.send(producer, topic, "order-7", "created");
            var b = Lab.send(producer, topic, "order-7", "paid");
            var unkeyed = Lab.send(producer, topic, null, "unkeyed");
            if (a.partition() != b.partition()) throw new IllegalStateException("Key moved partitions");
            System.out.printf("keyed=%d,%d; unkeyed=%d%n", a.partition(), b.partition(), unkeyed.partition());
            // endregion
        }

        // region producer-batches
        var batching = Map.of("linger.ms", 30, "batch.size", 32768, "compression.type", "lz4");
        try (var producer = Lab.producer(batching)) {
            var pending = new ArrayList<Future<RecordMetadata>>();
            for (int i = 0; i < 100; i++) {
                pending.add(producer.send(new ProducerRecord<>(topic, "order-7", "sample-".repeat(64) + i)));
            }
            for (var result : pending) result.get();
        }
        // endregion
        System.out.println("Confirmed 100 asynchronous batch records");
    }
}
