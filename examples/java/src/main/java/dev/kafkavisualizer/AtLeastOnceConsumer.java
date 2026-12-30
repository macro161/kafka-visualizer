package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Chapter 5: process first, commit second. */
public final class AtLeastOnceConsumer implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final Consumer<ConsumerRecord<String, String>> handler;

    AtLeastOnceConsumer(String servers, String topic, String groupId,
                        Consumer<ConsumerRecord<String, String>> handler) {
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            "auto.offset.reset", "earliest",
            "enable.auto.commit", false,
            "max.poll.records", 100,
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));
        this.topic = topic;
        this.handler = handler;
    }

    @Override
    public void run() {
        try (consumer) {
            consumer.subscribe(List.of(topic));
            // snippet:start commit-after
            // enable.auto.commit = false
            while (true) {
                var records = consumer.poll(Duration.ofMillis(500));

                for (TopicPartition tp : records.partitions()) {
                    var batch = records.records(tp);
                    for (var record : batch) {
                        handler.accept(record);   // must be idempotent
                    }
                    // Commit the NEXT offset to read, hence + 1.
                    long next = batch.get(batch.size() - 1).offset() + 1;
                    consumer.commitSync(Map.of(tp, new OffsetAndMetadata(next)));
                }
            }
            // snippet:end
        } catch (WakeupException e) {
            // Expected: stop() was called.
        }
    }

    public void stop() {
        consumer.wakeup();
    }
}
