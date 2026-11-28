package dev.deepdive;

import java.util.UUID;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootConfiguration
@EnableAutoConfiguration
public class OutboxDemo {
    static void run() {
        try (var context = new SpringApplicationBuilder(OutboxDemo.class).web(WebApplicationType.NONE)
                .properties("spring.main.banner-mode=off", "spring.datasource.url=jdbc:h2:mem:orders",
                        "spring.sql.init.mode=always").run()) {
            var jdbc = context.getBean(JdbcTemplate.class);
            var transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
            createOrder(jdbc, transaction, "order-1", false);
            createOrder(jdbc, transaction, "order-2", true);
            int orders = jdbc.queryForObject("select count(*) from orders", Integer.class);
            var outbox = jdbc.queryForList("select aggregate_id from outbox", String.class);
            if (orders != 1 || !outbox.equals(java.util.List.of("order-1"))) {
                throw new IllegalStateException("Order and outbox event must commit or roll back together");
            }
            System.out.println("One committed order and its outbox row; neither row survived the rollback");
        }
    }

    // region atomic-outbox
    static void createOrder(JdbcTemplate jdbc, TransactionTemplate tx, String orderId, boolean simulateFailure) {
        tx.executeWithoutResult(status -> {
            jdbc.update("insert into orders (id, status) values (?, ?)", orderId, "CREATED");
            jdbc.update("insert into outbox (id, aggregate_type, aggregate_id, type, payload) values (?, ?, ?, ?, ?)",
                    UUID.randomUUID().toString(), "orders", orderId, "created", "{\"status\":\"CREATED\"}");
            if (simulateFailure) status.setRollbackOnly();
        });
    }
    // endregion
}
