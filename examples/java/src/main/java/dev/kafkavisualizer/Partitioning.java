package dev.kafkavisualizer;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.utils.Utils;

/** Chapter 2: the key decides the partition, the partition decides the order. */
public final class Partitioning {

    // snippet:start partition-for-key
    /** What the built-in partitioner does when a record has a key. */
    static int partitionFor(String key, int partitionCount) {
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        return Utils.toPositive(Utils.murmur2(bytes)) % partitionCount;
    }
    // snippet:end

    static void sendKeyed(Producer<String, String> producer, String topic) {
        // snippet:start keyed-send
        // Same key, same partition, so these three stay in order.
        producer.send(new ProducerRecord<>(topic, "order-42", "created"));
        producer.send(new ProducerRecord<>(topic, "order-42", "paid"));
        producer.send(new ProducerRecord<>(topic, "order-42", "shipped"));

        // No key: the producer fills a batch for one partition, then
        // moves to another. Good spread, no ordering between records.
        producer.send(new ProducerRecord<>(topic, "page-viewed"));
        // snippet:end
    }

    private Partitioning() {}
}
