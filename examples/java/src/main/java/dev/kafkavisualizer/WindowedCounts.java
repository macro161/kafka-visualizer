package dev.kafkavisualizer;

import static org.apache.kafka.streams.kstream.Suppressed.BufferConfig.unbounded;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;

/** Stateful processing: clicks per user per minute, by the time the click happened. */
public final class WindowedCounts {

    static Topology topology(String input, String output) {
        // snippet:start streams-topology
        var strings = Serdes.String();
        var builder = new StreamsBuilder();

        builder.stream(input, Consumed.with(strings, strings))
            // The key does not change, so no repartition topic is needed.
            .groupByKey(Grouped.with(strings, strings))
            // One-minute windows, open 10 more seconds for late records.
            .windowedBy(TimeWindows.ofSizeAndGrace(
                Duration.ofMinutes(1), Duration.ofSeconds(10)))
            // State lives in RocksDB, backed by a changelog topic.
            .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>
                as("clicks-per-minute"))
            // One final result per window instead of every update.
            .suppress(Suppressed.untilWindowCloses(unbounded()))
            .toStream((w, count) -> w.key() + "@" + w.window().start())
            .mapValues(count -> count.toString())
            .to(output, Produced.with(strings, strings));
        // snippet:end
        return builder.build();
    }

    static Topology enrichment(String orders, String customers, String output) {
        var strings = Serdes.String();
        var builder = new StreamsBuilder();
        // snippet:start streams-join
        KTable<String, String> customer =
            builder.table(customers, Consumed.with(strings, strings));

        KStream<String, String> order =   // value: "customerId,amount"
            builder.stream(orders, Consumed.with(strings, strings));

        order
            // New key, so Streams sends everything through a repartition
            // topic before the join. That is one extra network round.
            .selectKey((orderId, value) -> value.split(",")[0])
            .join(customer, (value, name) -> name + " ordered " + value)
            .to(output, Produced.with(strings, strings));
        // snippet:end
        return builder.build();
    }

    static Properties config(String servers, String applicationId) {
        var props = new Properties();
        // snippet:start streams-config
        props.putAll(Map.of(
            // Group id, client id prefix and internal topic prefix in one.
            StreamsConfig.APPLICATION_ID_CONFIG, applicationId,
            StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, servers,
            // Output, state and input offsets commit as one transaction.
            StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                StreamsConfig.EXACTLY_ONCE_V2,
            // A second instance keeps a warm copy of every state store.
            StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1,
            // Internal topics are your database. Protect them like one.
            StreamsConfig.REPLICATION_FACTOR_CONFIG, 3,
            StreamsConfig.topicPrefix("min.insync.replicas"), 2,
            StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.StringSerde.class,
            StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.StringSerde.class));
        // snippet:end
        return props;
    }

    /** Starts the windowed count. Close the result to stop it. */
    static KafkaStreams start(String servers, String applicationId, String input, String output) {
        var streams = new KafkaStreams(topology(input, output), config(servers, applicationId));
        streams.start();
        return streams;
    }

    private WindowedCounts() {}
}
