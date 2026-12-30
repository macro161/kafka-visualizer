package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Chapter 11: one bad record must not stop a partition. */
public final class DeadLetterConsumer implements Runnable {

    interface Handler {
        void handle(byte[] key, byte[] value) throws Exception;
    }

    private static final int MAX_ATTEMPTS = 3;

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final Handler handler;

    DeadLetterConsumer(String servers, String topic, String groupId,
                       Producer<byte[], byte[]> producer, Handler handler) {
        // Read raw bytes: a deserialization error inside poll() is much harder to handle.
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            "auto.offset.reset", "earliest",
            "enable.auto.commit", false,
            "key.deserializer", ByteArrayDeserializer.class,
            "value.deserializer", ByteArrayDeserializer.class));
        this.producer = producer;
        this.topic = topic;
        this.handler = handler;
    }

    @Override
    public void run() {
        try (consumer) {
            consumer.subscribe(List.of(topic));
            while (true) {
                var records = consumer.poll(Duration.ofMillis(500));
                for (var record : records) {
                    process(record);
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            // Expected: stop() was called.
        } catch (Exception e) {
            // The dead letter write failed. Stop without committing: nothing is lost.
            throw new IllegalStateException(e);
        }
    }

    // snippet:start dead-letter
    private void process(ConsumerRecord<byte[], byte[]> record) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                handler.handle(record.key(), record.value());
                return;
            } catch (Exception e) {
                if (attempt == MAX_ATTEMPTS) {
                    sendToDeadLetters(record, e);
                    return;                    // move on, the partition flows
                }
                Thread.sleep(100L * attempt);  // stay under max.poll.interval.ms
            }
        }
    }

    private void sendToDeadLetters(ConsumerRecord<byte[], byte[]> record,
                                   Exception cause) throws Exception {
        var dead = new ProducerRecord<>(topic + ".dlq", record.key(), record.value());
        dead.headers()
            .add("error", String.valueOf(cause.getMessage()).getBytes())
            .add("source", (record.topic() + "-" + record.partition()
                + "@" + record.offset()).getBytes());
        producer.send(dead).get();   // confirm BEFORE committing the original
    }
    // snippet:end

    public void stop() {
        consumer.wakeup();
    }
}
