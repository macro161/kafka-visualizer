package dev.kafkavisualizer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Events, schemas and the outbox: save the event in the same database transaction as the data,
 * send it to Kafka afterwards, and drop duplicates on the other side. SQL is for PostgreSQL.
 */
public final class OutboxRelay {

    /** Any change the consumer makes in its own database. */
    interface Change {
        void apply(Connection db, String payload) throws SQLException;
    }

    static void createTables(Connection db) throws SQLException {
        try (var sql = db.createStatement()) {
            sql.execute("""
                CREATE TABLE IF NOT EXISTS orders (
                  id     VARCHAR(100) PRIMARY KEY,
                  status VARCHAR(20) NOT NULL)""");
            sql.execute("""
                CREATE TABLE IF NOT EXISTS outbox (
                  id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                  event_id   VARCHAR(36)  NOT NULL UNIQUE,
                  topic      VARCHAR(249) NOT NULL,
                  record_key VARCHAR(100) NOT NULL,
                  payload    VARCHAR      NOT NULL)""");
            sql.execute("""
                CREATE TABLE IF NOT EXISTS inbox (
                  consumer VARCHAR(100) NOT NULL,
                  event_id VARCHAR(36)  NOT NULL,
                  PRIMARY KEY (consumer, event_id))""");
        }
    }

    static void placeOrder(Connection db, String topic, String orderId) throws SQLException {
        // snippet:start outbox-write
        db.setAutoCommit(false);
        try (var order = db.prepareStatement(
                 "INSERT INTO orders (id, status) VALUES (?, 'CREATED')");
             var event = db.prepareStatement("""
                 INSERT INTO outbox (event_id, topic, record_key, payload)
                 VALUES (?, ?, ?, ?)""")) {

            order.setString(1, orderId);
            order.executeUpdate();

            event.setString(1, UUID.randomUUID().toString());
            event.setString(2, topic);
            event.setString(3, orderId);   // the Kafka key
            event.setString(4, "{\"type\":\"OrderCreated\",\"id\":\"" + orderId + "\"}");
            event.executeUpdate();

            db.commit();                   // both rows or neither
        } catch (SQLException e) {
            db.rollback();
            throw e;
        }
        // snippet:end
    }

    /** Sends one batch and returns how many events were in it. Call it in a loop. */
    static int relayBatch(Connection db, Producer<String, String> producer) throws Exception {
        // snippet:start outbox-relay
        db.setAutoCommit(false);
        // SKIP LOCKED lets a second relay take other rows instead of waiting.
        // It also lets that relay overtake this one: see the edge cases.
        try (var pick = db.prepareStatement("""
                 SELECT id, event_id, topic, record_key, payload
                 FROM outbox ORDER BY id LIMIT 100
                 FOR UPDATE SKIP LOCKED""");
             var remove = db.prepareStatement("DELETE FROM outbox WHERE id = ?");
             var rows = pick.executeQuery()) {

            var sent = new ArrayList<Future<RecordMetadata>>();
            while (rows.next()) {
                var record = new ProducerRecord<>(rows.getString("topic"),
                    rows.getString("record_key"), rows.getString("payload"));
                record.headers().add("event-id",
                    rows.getString("event_id").getBytes(StandardCharsets.UTF_8));
                sent.add(producer.send(record));

                remove.setLong(1, rows.getLong("id"));
                remove.addBatch();
            }
            for (var result : sent) result.get();   // Kafka has all of them...
            if (!sent.isEmpty()) remove.executeBatch();
            db.commit();                            // ...before the rows go away
            return sent.size();
        } catch (Exception e) {
            db.rollback();                          // sent again next time
            throw e;
        }
        // snippet:end
    }

    /** Applies the change once per event id. Returns false for a duplicate. */
    static boolean handleOnce(Connection db, String consumerName,
                              ConsumerRecord<String, String> record, Change change)
            throws SQLException {
        // snippet:start inbox
        var eventId = new String(record.headers().lastHeader("event-id").value(),
            StandardCharsets.UTF_8);

        db.setAutoCommit(false);
        try (var inbox = db.prepareStatement("""
                INSERT INTO inbox (consumer, event_id) VALUES (?, ?)
                ON CONFLICT DO NOTHING""")) {
            inbox.setString(1, consumerName);
            inbox.setString(2, eventId);

            boolean first = inbox.executeUpdate() == 1;
            if (first) change.apply(db, record.value());
            db.commit();      // the change and the event id, together
            return first;     // commit the Kafka offset after this
        } catch (SQLException | RuntimeException e) {
            db.rollback();
            throw e;
        }
        // snippet:end
    }

    private OutboxRelay() {}
}
