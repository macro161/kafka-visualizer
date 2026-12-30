package dev.kafkavisualizer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Chapter 9: read, transform, write and commit as one atomic step. */
public final class TransactionalPipeline implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final KafkaProducer<String, String> producer;
    private final String input;
    private final String output;

    TransactionalPipeline(String servers, String input, String output, String groupId) {
        this.input = input;
        this.output = output;
        // snippet:start tx-config
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            "isolation.level", "read_committed",  // skip aborted records
            "enable.auto.commit", false,          // the producer commits
            "auto.offset.reset", "earliest",
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));

        this.producer = new KafkaProducer<>(Map.of(
            "bootstrap.servers", servers,
            // Stable across restarts, unique per running instance.
            "transactional.id", groupId + "-0",
            "key.serializer", StringSerializer.class,
            "value.serializer", StringSerializer.class));
        // snippet:end
    }

    @Override
    public void run() {
        try (consumer; producer) {
            // snippet:start tx-loop
            producer.initTransactions();   // fences an older copy of us
            consumer.subscribe(List.of(input));

            while (true) {
                var records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) continue;

                producer.beginTransaction();
                try {
                    var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var r : records) {
                        producer.send(new ProducerRecord<>(
                            output, r.key(), r.value().toUpperCase()));
                        offsets.put(new TopicPartition(r.topic(), r.partition()),
                            new OffsetAndMetadata(r.offset() + 1));
                    }
                    // Output records and input offsets commit together.
                    producer.sendOffsetsToTransaction(
                        offsets, consumer.groupMetadata());
                    producer.commitTransaction();
                } catch (ProducerFencedException | OutOfOrderSequenceException
                         | AuthorizationException e) {
                    throw e;               // cannot continue: stop
                } catch (KafkaException e) {
                    producer.abortTransaction();
                    rewindToCommitted();   // read the same records again
                }
            }
            // snippet:end
        } catch (WakeupException e) {
            // Expected: stop() was called.
        }
    }

    private void rewindToCommitted() {
        var committed = consumer.committed(consumer.assignment());
        for (var tp : consumer.assignment()) {
            var offset = committed.get(tp);
            if (offset != null) {
                consumer.seek(tp, offset.offset());
            } else {
                consumer.seekToBeginning(List.of(tp));
            }
        }
    }

    public void stop() {
        consumer.wakeup();
    }
}
