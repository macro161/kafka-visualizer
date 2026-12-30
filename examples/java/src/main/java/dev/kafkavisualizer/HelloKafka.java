package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Chapter 1: append to the log, then read it twice. */
public final class HelloKafka {

    static void append(String servers, String topic) throws Exception {
        // snippet:start hello-append
        Map<String, Object> config = Map.of(
            "bootstrap.servers", servers,
            "key.serializer", StringSerializer.class,
            "value.serializer", StringSerializer.class);

        try (var producer = new KafkaProducer<String, String>(config)) {
            var record = new ProducerRecord<>(topic, "order-1", "created");

            // send() is asynchronous. get() waits for the broker's answer.
            var metadata = producer.send(record).get();
            System.out.printf("partition %d, offset %d%n",
                metadata.partition(), metadata.offset());
        }
        // snippet:end
    }

    static int readFromStart(String servers, String topic, int partition) {
        // snippet:start hello-read
        Map<String, Object> config = Map.of(
            "bootstrap.servers", servers,
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class);

        int seen = 0;
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            var tp = new TopicPartition(topic, partition);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));

            // Stop at the end of the log as it is right now.
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            while (consumer.position(tp) < end) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    System.out.printf("%d: %s%n", r.offset(), r.value());
                    seen++;
                }
            }
        }
        // Run it again: same records. Reading never removes anything.
        // snippet:end
        return seen;
    }

    private HelloKafka() {}
}
