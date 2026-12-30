package dev.kafkavisualizer;

import java.util.List;
import org.apache.kafka.clients.admin.Admin;

/** Chapter 13: ask the cluster who leads what. */
public final class ClusterInspector {

    static void print(Admin admin, String topic) throws Exception {
        // snippet:start inspect
        var cluster = admin.describeCluster();
        System.out.println("Brokers: " + cluster.nodes().get());

        var quorum = admin.describeMetadataQuorum().quorumInfo().get();
        System.out.println("Active controller: " + quorum.leaderId());

        var info = admin.describeTopics(List.of(topic))
            .allTopicNames().get().get(topic);
        for (var p : info.partitions()) {
            boolean healthy = p.isr().size() == p.replicas().size();
            System.out.printf("p%d leader=%s isr=%d/%d %s%n",
                p.partition(), p.leader().idString(),
                p.isr().size(), p.replicas().size(),
                healthy ? "ok" : "UNDER-REPLICATED");
        }
        // snippet:end
    }

    private ClusterInspector() {}
}
