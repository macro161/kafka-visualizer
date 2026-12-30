package dev.kafkavisualizer;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Chapter 7: hand partitions over cleanly when the group changes. */
public final class RebalanceAwareConsumer implements Runnable {

    final CountDownLatch assigned = new CountDownLatch(1);
    private final Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();
    private final KafkaConsumer<String, String> consumer;
    private final String topic;

    RebalanceAwareConsumer(String servers, String topic, String groupId, String instanceId) {
        // snippet:start rebalance-config
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            // The broker-driven protocol. Opt-in on 4.x clients.
            "group.protocol", "consumer",
            // Static membership: a restart within the session timeout
            // gets the same partitions back, with no rebalance.
            "group.instance.id", instanceId,
            "enable.auto.commit", false,
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));
        // snippet:end
        this.topic = topic;
    }

    @Override
    public void run() {
        try (consumer) {
            // snippet:start rebalance-listener
            consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> gone) {
                    // Last chance to commit before someone else takes over.
                    var mine = new HashMap<>(done);
                    mine.keySet().retainAll(gone);
                    consumer.commitSync(mine);
                    done.keySet().removeAll(gone);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> gone) {
                    // Too late: another member already owns them. Don't commit.
                    done.keySet().removeAll(gone);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> added) {
                    System.out.println("Now also reading " + added);
                    assigned.countDown();
                }
            });
            // snippet:end
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    done.put(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1));
                }
            }
        } catch (WakeupException e) {
            // Expected: stop() was called.
        }
    }

    public void stop() {
        consumer.wakeup();
    }
}
