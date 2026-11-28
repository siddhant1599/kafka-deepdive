package dev.deepdive;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

final class DeduplicatingSink implements AutoCloseable {
    private final Connection db;

    DeduplicatingSink(String id) throws SQLException {
        db = DriverManager.getConnection("jdbc:h2:mem:dedup-" + id);
        try (var setup = db.createStatement()) {
            setup.execute("create table processed_events (id varchar(80) primary key)");
            setup.execute("create table fulfillment (count_applied int not null)");
            setup.execute("insert into fulfillment values (0)");
        }
        db.setAutoCommit(false);
    }

    // region idempotent-sink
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
    // endregion

    int effects() throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery("select count_applied from fulfillment")) {
            if (!rows.next()) throw new IllegalStateException("Missing fulfillment counter");
            return rows.getInt(1);
        }
    }

    @Override
    public void close() throws SQLException {
        db.close();
    }
}
