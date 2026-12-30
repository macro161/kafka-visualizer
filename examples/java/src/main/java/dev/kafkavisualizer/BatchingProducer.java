package dev.kafkavisualizer;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/** Chapter 3: trade a few milliseconds of waiting for far fewer requests. */
public final class BatchingProducer {

    static Properties config(String servers) {
        // snippet:start batching-config
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class);

        // Send when a batch is full OR has waited this long.
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);

        // Whole batches are compressed, so bigger batches shrink better.
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        // snippet:end
        return props;
    }

    static int sendMany(String servers, String topic, int count) {
        var failures = new AtomicInteger();
        // snippet:start batching-send
        try (var producer = new KafkaProducer<String, String>(config(servers))) {
            for (int i = 0; i < count; i++) {
                var record = new ProducerRecord<>(topic, "user-" + i % 10, "click " + i);

                // Never call get() per record: that sends batches of one.
                producer.send(record, (metadata, error) -> {
                    if (error != null) {
                        failures.incrementAndGet();
                        System.err.println("Lost: " + error.getMessage());
                    }
                });
            }
        } // close() flushes whatever is still waiting
        // snippet:end
        return failures.get();
    }

    private BatchingProducer() {}
}
