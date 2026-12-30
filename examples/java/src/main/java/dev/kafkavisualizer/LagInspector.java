package dev.kafkavisualizer;

import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;

/** Chapter 6: lag is the end of the log minus the committed offset. */
public final class LagInspector {

    // snippet:start lag
    static Map<Integer, Long> lagByPartition(Admin admin, String groupId)
            throws Exception {
        var committed = admin.listConsumerGroupOffsets(groupId)
            .partitionsToOffsetAndMetadata().get();

        var ends = admin.listOffsets(committed.keySet().stream()
            .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest())))
            .all().get();

        var lag = new TreeMap<Integer, Long>();
        committed.forEach((tp, offset) -> {
            // A partition with no commit yet comes back as null.
            if (offset != null) {
                lag.put(tp.partition(), ends.get(tp).offset() - offset.offset());
            }
        });
        return lag;
    }
    // snippet:end

    private LagInspector() {}
}
