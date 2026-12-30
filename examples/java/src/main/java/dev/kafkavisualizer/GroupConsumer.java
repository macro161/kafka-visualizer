package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Chapter 4: one member of a consumer group. Start more copies to share the work. */
public final class GroupConsumer implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final Consumer<ConsumerRecord<String, String>> handler;

    GroupConsumer(String servers, String topic, String groupId,
                  Consumer<ConsumerRecord<String, String>> handler) {
        // snippet:start group-config
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            // Same group.id: split the partitions between you.
            // Different group.id: everyone gets every record.
            "group.id", groupId,
            // Only used when the group has no committed offset yet.
            "auto.offset.reset", "earliest",
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));
        // snippet:end
        this.topic = topic;
        this.handler = handler;
    }

    // snippet:start group-loop
    @Override
    public void run() {
        try (consumer) {
            consumer.subscribe(List.of(topic));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    handler.accept(record);
                }
            }
        } catch (WakeupException e) {
            // Expected: stop() was called.
        } // close() commits (auto-commit is on) and leaves the group
    }

    /** The only consumer method that is safe to call from another thread. */
    public void stop() {
        consumer.wakeup();
    }
    // snippet:end
}
