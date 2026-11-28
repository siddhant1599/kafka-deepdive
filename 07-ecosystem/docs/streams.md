# Kafka Streams transforms, joins, state and windows

**Level:** SDE2 · [Project lab](../README.md)

```text
purchase[sku] ──join── catalog table[sku] → re-key by category
                                            → 1-minute event-time count → output
```

Kafka Streams is a Java library embedded in your app, not a separate processing cluster. A KTable represents the latest value per key, and this topology joins purchases against the table, groups by category and maintains windowed counts. Re-keying can trigger an internal repartition topic, and stores can be restored from Kafka changelogs. Windows group by record timestamps; this no-grace example drops events arriving after a window is closed by stream time.

<!-- snippet: 07-ecosystem/src/main/java/dev/deepdive/StreamsDemo.java#stream-topology -->

[Open StreamsDemo.java on GitHub (lines 34–43)](../src/main/java/dev/deepdive/StreamsDemo.java#L34-L43)

```java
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
```

<!-- /snippet -->

**Try it:** Observe the catalog-enriched result count up to two; explain what changes if the catalog update has not reached the local store.
