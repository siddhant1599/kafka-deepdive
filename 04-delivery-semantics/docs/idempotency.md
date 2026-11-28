# Idempotent consumption and duplicate side effects

**Level:** SDE2 · [Project lab](../README.md)

```text
event e7 → [event ID already seen?] → new: apply once / seen: ignore
```

An at-least-once consumer should use a stable business event ID. For a database sink, insert it into a unique-key processed-events table and apply the business change in the same database transaction; if the event ID was already present, skip the change. A separate dedup write before or after the effect opens another crash window. The lab uses a real H2 transaction, with an in-memory database for convenience.

<!-- snippet: 04-delivery-semantics/src/main/java/dev/deepdive/DeduplicatingSink.java#idempotent-sink -->

[Open DeduplicatingSink.java on GitHub (lines 21–32)](../src/main/java/dev/deepdive/DeduplicatingSink.java#L21-L32)

```java
void apply(String eventId) throws SQLException {
    try (var remember = db.prepareStatement("insert into processed_events values (?)");
            var effect = db.createStatement()) {
        remember.setString(1, eventId);
        remember.executeUpdate();
        effect.executeUpdate("update fulfillment set count_applied = count_applied + 1");
        db.commit();
    } catch (SQLException error) {
        db.rollback();
        if (!"23505".equals(error.getSQLState())) throw error; // The event ID already committed.
    }
}
```

<!-- /snippet -->

**Try it:** What happens if the application processes two deliveries of the same event concurrently?
