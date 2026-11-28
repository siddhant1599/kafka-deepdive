package dev.deepdive;

import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.QueryableStoreTypes;

final class StreamsDemo {
    static void run() throws Exception {
        String id = Lab.runId();
        String products = "streams-products-" + id;
        String purchases = "streams-purchases-" + id;
        String totals = "streams-totals-" + id;
        for (String topic : List.of(products, purchases, totals)) Lab.topic(topic, 1);
        var stateDir = Files.createTempDirectory("kafka-deepdive-streams-");

        // region stream-topology
        var builder = new StreamsBuilder();
        var catalog = builder.<String, String>table(products, Materialized.as("product-store"));
        builder.<String, String>stream(purchases)
                .join(catalog, (order, category) -> category)
                .groupBy((sku, category) -> category, Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                .count()
                .toStream()
                .map((window, count) -> KeyValue.pair(window.key() + "@" + window.window().startTime(), count.toString()))
                .to(totals, Produced.with(Serdes.String(), Serdes.String()));
        // endregion
        var config = new Properties();
        config.putAll(Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "streams-demo-" + id,
                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.bootstrap(),
                StreamsConfig.STATE_DIR_CONFIG, stateDir.toString(),
                StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName(),
                StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName(),
                StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100, "statestore.cache.max.bytes", 0));

        try (var streams = new KafkaStreams(builder.build(), config);
                var producer = Lab.producer(Map.of());
                var reader = Lab.consumer("streams-results-" + id, Map.of())) {
            Lab.send(producer, products, "sku-7", "books");
            streams.start();
            Lab.awaitCount("materialized catalog", 1, () -> catalogReady(streams) ? 1 : 0, () -> {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            });
            long timestamp = System.currentTimeMillis();
            producer.send(new ProducerRecord<>(purchases, null, timestamp, "sku-7", "order-1")).get();
            producer.send(new ProducerRecord<>(purchases, null, timestamp, "sku-7", "order-2")).get();
            reader.subscribe(List.of(totals));
            var windowTotals = new ArrayList<String>();
            Lab.awaitCount("window total of 2", 1, () -> windowTotals.contains("2") ? 1 : 0,
                    () -> reader.poll(Lab.POLL).forEach(record -> {
                        windowTotals.add(record.value());
                        System.out.printf("Window %s count=%s%n", record.key(), record.value());
                    }));
        } finally {
            try (var paths = Files.walk(stateDir)) {
                for (var path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }

    private static boolean catalogReady(KafkaStreams streams) {
        try {
            var store = streams.store(StoreQueryParameters.fromNameAndType("product-store",
                    QueryableStoreTypes.<String, String>keyValueStore()));
            return "books".equals(store.get("sku-7"));
        } catch (InvalidStateStoreException ignored) {
            return false;
        }
    }
}
