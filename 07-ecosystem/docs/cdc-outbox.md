# CDC, Debezium and the transactional outbox

**Level:** SDE2 · [Project lab](../README.md)

```text
database transaction: [order row + outbox row]
committed WAL → Debezium/Connect → Kafka topic → idempotent consumer
```

A transactional outbox avoids an application-level dual-write gap by inserting a business row and an event row in the same database transaction. CDC tools such as Debezium read committed database log changes; the outbox event router can send those rows into business topics keyed by aggregate ID while keeping the event ID for deduplication. The Spring Boot/H2 lab proves both rows commit or roll back together; it does not run Debezium. A PostgreSQL connector template is included for a separate deployment with logical replication, a publication and the connector installed.

<!-- snippet: 07-ecosystem/src/main/java/dev/deepdive/OutboxDemo.java#atomic-outbox -->

[Open OutboxDemo.java on GitHub (lines 33–40)](../src/main/java/dev/deepdive/OutboxDemo.java#L33-L40)

```java
static void createOrder(JdbcTemplate jdbc, TransactionTemplate tx, String orderId, boolean simulateFailure) {
    tx.executeWithoutResult(status -> {
        jdbc.update("insert into orders (id, status) values (?, ?)", orderId, "CREATED");
        jdbc.update("insert into outbox (id, aggregate_type, aggregate_id, type, payload) values (?, ?, ?, ?, ?)",
                UUID.randomUUID().toString(), "orders", orderId, "created", "{\"status\":\"CREATED\"}");
        if (simulateFailure) status.setRollbackOnly();
    });
}
```

<!-- /snippet -->

<!-- snippet: 07-ecosystem/connect/debezium-outbox.properties#cdc-routing -->

[Open debezium-outbox.properties on GitHub (lines 15–21)](../connect/debezium-outbox.properties#L15-L21)

```properties
table.include.list=public.outbox
transforms=route
transforms.route.type=io.debezium.transforms.outbox.EventRouter
transforms.route.table.field.event.id=id
transforms.route.table.field.event.key=aggregate_id
transforms.route.table.field.event.payload=payload
transforms.route.route.by.field=aggregate_type
```

<!-- /snippet -->

**Try it:** What should happen if the connector republishes an outbox row after its own offset write is interrupted?
