package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Chapter 12: a share group works like a queue on top of a topic. */
public final class SharedQueueWorker implements Runnable {

    /** Thrown when a later attempt could work. */
    static final class TemporaryException extends RuntimeException {}

    private final KafkaShareConsumer<String, String> consumer;
    private final String topic;
    private final Consumer<ConsumerRecord<String, String>> job;

    SharedQueueWorker(String servers, String topic, String groupId,
                      Consumer<ConsumerRecord<String, String>> job) {
        this.consumer = new KafkaShareConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            "share.acknowledgement.mode", "explicit",
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));
        this.topic = topic;
        this.job = job;
    }

    @Override
    public void run() {
        try (consumer) {
            // snippet:start share-loop
            // share.acknowledgement.mode = explicit
            consumer.subscribe(List.of(topic));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    try {
                        job.accept(record);
                        consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                    } catch (TemporaryException e) {
                        // Give it back. Any worker may get it next.
                        consumer.acknowledge(record, AcknowledgeType.RELEASE);
                    } catch (RuntimeException e) {
                        // Never deliver it again.
                        consumer.acknowledge(record, AcknowledgeType.REJECT);
                    }
                }
                consumer.commitSync();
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
