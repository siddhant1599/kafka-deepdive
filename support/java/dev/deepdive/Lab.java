package dev.deepdive;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class Lab {
    public static final Duration POLL = Duration.ofMillis(250);

    private Lab() {}

    public static String bootstrap() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
    }

    public static String runId() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    public static Map<String, Object> config() {
        return new HashMap<>(Map.of("bootstrap.servers", bootstrap(), "request.timeout.ms", 5000,
                "default.api.timeout.ms", 15000));
    }

    public static KafkaProducer<String, String> producer(Map<String, ?> overrides) {
        var props = config();
        props.put("delivery.timeout.ms", 15000);
        props.put("max.block.ms", 15000);
        props.putAll(overrides);
        return new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
    }

    public static KafkaConsumer<String, String> consumer(String group, Map<String, ?> overrides) {
        var props = config();
        props.putAll(Map.of("group.id", group, "group.protocol", "classic", "auto.offset.reset", "earliest",
                "enable.auto.commit", false));
        props.putAll(overrides);
        return new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
    }

    public static void topic(String name, int partitions, int rf, Map<String, String> settings) throws Exception {
        try (var admin = Admin.create(config())) {
            try {
                admin.createTopics(List.of(new NewTopic(name, partitions, (short) rf).configs(settings))).all().get();
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) throw e;
            }
        }
    }

    public static void topic(String name, int partitions) throws Exception {
        topic(name, partitions, 1, Map.of());
    }

    public static RecordMetadata send(KafkaProducer<String, String> producer, String topic, String key, String value)
            throws Exception {
        return producer.send(new ProducerRecord<>(topic, key, value)).get();
    }

    public static void awaitCount(String description, int expected, IntSupplier count, Runnable step) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (count.getAsInt() < expected && System.nanoTime() < deadline) step.run();
        if (count.getAsInt() < expected) {
            throw new IllegalStateException(description + ": expected " + expected + ", got " + count.getAsInt());
        }
    }

    public static void read(String topic, String group, int count, Consumer<ConsumerRecord<String, String>> action) {
        try (var reader = consumer(group, Map.of())) {
            reader.subscribe(List.of(topic));
            var seen = new java.util.concurrent.atomic.AtomicInteger();
            awaitCount(topic, count, seen::get, () -> {
                for (var record : reader.poll(POLL)) {
                    action.accept(record);
                    seen.incrementAndGet();
                }
            });
        }
    }
}
