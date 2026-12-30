package dev.kafkavisualizer;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Kafka in a Java service: one poll thread, many virtual threads doing the work.
 *
 * <p>Records with the same key run one after another. Offsets are committed only up to the
 * oldest record that is still running, so a crash repeats records but never skips one.
 *
 * <p>The handler must be thread-safe and idempotent. It should deal with its own retries and
 * dead letters: an exception that escapes stops this consumer without committing past it.
 */
public final class ParallelConsumer implements Runnable {

    private static final int PAUSE_AT = 500;    // unfinished records per partition
    private static final int RESUME_AT = 250;
    private static final Duration DRAIN_LIMIT = Duration.ofSeconds(10);
    private static final Duration COMMIT_EVERY = Duration.ofSeconds(1);

    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final Consumer<ConsumerRecord<String, String>> handler;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();

    // Only the poll thread touches these two maps.
    private final Map<TopicPartition, PartitionWork> work = new HashMap<>();
    private final Map<TopicPartition, Long> committed = new HashMap<>();
    private long lastCommit = System.nanoTime();
    private volatile Throwable failure;

    ParallelConsumer(String servers, String topic, String groupId,
                     Consumer<ConsumerRecord<String, String>> handler) {
        this.consumer = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", servers,
            "group.id", groupId,
            "auto.offset.reset", "earliest",
            "enable.auto.commit", false,
            "max.poll.records", 200,
            "key.deserializer", StringDeserializer.class,
            "value.deserializer", StringDeserializer.class));
        this.topic = topic;
        this.handler = handler;
    }

    /** What is still running for one partition. */
    private final class PartitionWork {

        // snippet:start parallel-offsets
        private final NavigableSet<Long> running = new ConcurrentSkipListSet<>();
        private final Map<String, CompletableFuture<Void>> tails =
            new ConcurrentHashMap<>();
        private volatile boolean abandoned;
        private long next = -1;

        /** Poll thread only. Queues the record behind the last one with its key. */
        void submit(ConsumerRecord<String, String> record) {
            running.add(record.offset());
            next = record.offset() + 1;
            var key = record.key() != null ? record.key() : "@" + record.offset();

            var before = tails.getOrDefault(key, CompletableFuture.completedFuture(null));
            var task = before.thenRunAsync(() -> {
                if (abandoned) throw new CancellationException();
                handler.accept(record);
                running.remove(record.offset());   // only after success
            }, workers);

            tails.put(key, task);
            task.whenComplete((ok, error) -> {
                if (error == null) tails.remove(key, task);
                else if (!abandoned) failure = error;
            });
        }

        /** Everything below this offset is finished. */
        long safeOffset() {
            Long oldest = running.ceiling(0L);
            return oldest != null ? oldest : next;
        }
        // snippet:end

        /** Waits for running records, then stops the ones that have not started. */
        void drain(Duration limit) {
            try {
                CompletableFuture.allOf(tails.values().toArray(new CompletableFuture<?>[0]))
                    .get(limit.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException e) {
                // Unfinished offsets stay in the set, so they are not committed.
            }
            abandoned = true;
        }
    }

    // snippet:start parallel-loop
    @Override
    public void run() {
        try (workers; consumer) {   // the consumer closes first
            consumer.subscribe(List.of(topic), new HandOver());
            while (true) {
                // Never blocks on the work, so max.poll.interval.ms is safe.
                for (var record : consumer.poll(Duration.ofMillis(100))) {
                    var tp = new TopicPartition(record.topic(), record.partition());
                    work.get(tp).submit(record);
                }
                if (failure != null) throw new IllegalStateException(failure);

                work.forEach((tp, part) -> {
                    int unfinished = part.running.size();
                    if (unfinished >= PAUSE_AT) consumer.pause(List.of(tp));
                    else if (unfinished <= RESUME_AT) consumer.resume(List.of(tp));
                });
                commitFinished();
            }
        } catch (WakeupException e) {
            // Expected: stop() was called. close() runs onPartitionsRevoked.
        }
    }
    // snippet:end

    private void commitFinished() {
        if (System.nanoTime() - lastCommit < COMMIT_EVERY.toNanos()) return;
        lastCommit = System.nanoTime();
        var offsets = finished(work.keySet());
        if (offsets.isEmpty()) return;
        // Async is fine here: a failed commit is covered by the next, higher one.
        consumer.commitAsync(offsets, (done, error) -> {
            if (error != null) System.err.println("Commit failed, will try again: " + error);
            else done.forEach((tp, offset) -> {
                if (work.containsKey(tp)) committed.merge(tp, offset.offset(), Math::max);
            });
        });
    }

    private Map<TopicPartition, OffsetAndMetadata> finished(Collection<TopicPartition> partitions) {
        var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (var tp : partitions) {
            var part = work.get(tp);
            if (part == null || part.next < 0) continue;
            long safe = part.safeOffset();
            if (safe > committed.getOrDefault(tp, -1L)) offsets.put(tp, new OffsetAndMetadata(safe));
        }
        return offsets;
    }

    // snippet:start parallel-handover
    private final class HandOver implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> added) {
            added.forEach(tp -> work.put(tp, new PartitionWork()));
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> gone) {
            // Finish what is running, commit it, then let go.
            long deadline = System.nanoTime() + DRAIN_LIMIT.toNanos();
            for (var tp : gone) {
                long left = Math.max(0, deadline - System.nanoTime());
                work.get(tp).drain(Duration.ofNanos(left));
            }
            var offsets = finished(gone);
            forget(gone);
            if (!offsets.isEmpty()) consumer.commitSync(offsets);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> gone) {
            // Someone else owns them already. Stop, and commit nothing.
            for (var tp : gone) work.get(tp).abandoned = true;
            forget(gone);
        }
    }
    // snippet:end

    private void forget(Collection<TopicPartition> gone) {
        work.keySet().removeAll(gone);
        committed.keySet().removeAll(gone);
    }

    // snippet:start parallel-stop
    /** Call from a shutdown hook, then join the thread that runs run(). */
    public void stop() {
        consumer.wakeup();   // the only consumer method other threads may call
    }
    // snippet:end
}
