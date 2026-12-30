package dev.kafkavisualizer;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;

/** Chapters 8 and 10: topics as code. */
public final class TopicSetup {

    static void durableTopic(Admin admin, String name) throws Exception {
        // snippet:start durable-topic
        var orders = new NewTopic(name, 6, (short) 3)   // 6 partitions, 3 copies
            .configs(Map.of(
                // acks=all needs at least 2 copies written, or it fails.
                "min.insync.replicas", "2",
                // Never let an out-of-date replica become leader.
                "unclean.leader.election.enable", "false",
                "retention.ms", String.valueOf(7L * 24 * 60 * 60 * 1000)));

        admin.createTopics(List.of(orders)).all().get();
        // snippet:end
    }

    static void compactedTopic(Admin admin, String name) throws Exception {
        // snippet:start compacted-topic
        var customers = new NewTopic(name, 6, (short) 3)
            .configs(Map.of(
                "cleanup.policy", "compact",
                // Start cleaning when 20% of the log is new since last time.
                "min.cleanable.dirty.ratio", "0.2",
                // Roll segments daily: the active one is never compacted.
                "segment.ms", String.valueOf(24L * 60 * 60 * 1000),
                // Keep delete markers for a day so slow readers see them.
                "delete.retention.ms", String.valueOf(24L * 60 * 60 * 1000)));

        admin.createTopics(List.of(customers)).all().get();
        // snippet:end
    }

    private TopicSetup() {}
}
