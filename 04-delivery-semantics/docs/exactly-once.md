# Kafka transactions and exactly-once boundaries

**Level:** SDE2 · [Project lab](../README.md)

```text
input offsets + output records ──one Kafka transaction──> committed or aborted
read_committed consumer ──> committed output only
```

A transactional producer can commit Kafka output records and consumer-group offsets atomically with sendOffsetsToTransaction. A downstream read_committed consumer excludes aborted output and only reads to the last stable offset while transactions remain open. The demo intentionally aborts one write before publishing visible output. This protocol does not atomically cover an HTTP call or arbitrary database; use suitable sink semantics, an idempotency key or an outbox/inbox pattern.

<!-- snippet: 04-delivery-semantics/src/main/java/dev/deepdive/App.java#kafka-transaction -->

[Open App.java on GitHub (lines 58–73)](../src/main/java/dev/deepdive/App.java#L58-L73)

```java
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
```

<!-- /snippet -->

**Try it:** Explain why restarting from committed offsets after an abort is safer than continuing from the already-advanced local position.
