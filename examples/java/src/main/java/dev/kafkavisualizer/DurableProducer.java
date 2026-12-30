package dev.kafkavisualizer;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/** Chapters 8 and 9: a producer that does not lose or duplicate records. */
public final class DurableProducer {

    static KafkaProducer<String, String> create(String servers) {
        // snippet:start durable-producer
        // The first two are defaults since Kafka 3.0. Writing them down
        // stops someone from switching them off without noticing.
        return new KafkaProducer<>(Map.of(
            "bootstrap.servers", servers,
            "acks", "all",
            "enable.idempotence", true,
            // Total time to keep retrying before the callback gets an error.
            "delivery.timeout.ms", 120_000,
            "key.serializer", StringSerializer.class,
            "value.serializer", StringSerializer.class));
        // snippet:end
    }

    static CompletableFuture<Long> send(Producer<String, String> producer,
                                        String topic, String key, String value) {
        // snippet:start durable-send
        var result = new CompletableFuture<Long>();
        producer.send(new ProducerRecord<>(topic, key, value), (meta, error) -> {
            if (error == null) {
                result.complete(meta.offset());
            } else {
                // RetriableException: Kafka kept retrying until
                // delivery.timeout.ms ran out.
                // Others (too large, not authorized): retrying cannot help.
                // Either way it may not be stored, so tell the caller.
                result.completeExceptionally(error);
            }
        });
        // snippet:end
        return result;
    }

    private DurableProducer() {}
}
