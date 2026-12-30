package dev.kafkavisualizer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Runs every example against a real three-broker cluster and checks the result.
 *
 * <pre>
 * docker compose up -d --wait
 * mvn -f examples/java/pom.xml compile exec:java
 * </pre>
 */
public final class RunAll {

    private static final String SERVERS =
        System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094");
    private static final String RUN = Long.toString(System.currentTimeMillis(), 36);

    public static void main(String[] args) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", SERVERS));
             var producer = DurableProducer.create(SERVERS)) {

            step("Chapters 1 and 2: log and partitions");
            String events = topic(admin, "events", 3);
            HelloKafka.append(SERVERS, events);
            int partition = Partitioning.partitionFor("order-1", 3);
            check(HelloKafka.readFromStart(SERVERS, events, partition) == 1, "first read sees the record");
            check(HelloKafka.readFromStart(SERVERS, events, partition) == 1, "second read sees it again");
            for (int i = 0; i < 50; i++) {
                String key = "key-" + i;
                var meta = producer.send(new ProducerRecord<>(events, key, "x")).get();
                check(meta.partition() == Partitioning.partitionFor(key, 3), null);
            }
            check(true, "50 keys landed where murmur2 said they would");
            Partitioning.sendKeyed(producer, events);

            step("Chapter 3: batching");
            String clicks = topic(admin, "clicks", 3);
            check(BatchingProducer.sendMany(SERVERS, clicks, 1000) == 0, "1000 records sent, none failed");

            step("Chapter 4: consumer group");
            var seen = new AtomicInteger();
            var one = new GroupConsumer(SERVERS, clicks, "group-" + RUN, r -> seen.incrementAndGet());
            var two = new GroupConsumer(SERVERS, clicks, "group-" + RUN, r -> seen.incrementAndGet());
            runUntil(() -> seen.get() >= 1000, List.of(one, two), () -> { one.stop(); two.stop(); });
            check(seen.get() >= 1000, "two members read all 1000 records between them");

            step("Chapters 5 and 6: commits and lag");
            var processed = new AtomicInteger();
            String group = "commits-" + RUN;
            var careful = new AtLeastOnceConsumer(SERVERS, clicks, group, r -> processed.incrementAndGet());
            runUntil(() -> processed.get() >= 1000, List.of(careful), careful::stop);
            var lag = LagInspector.lagByPartition(admin, group);
            check(lag.values().stream().mapToLong(Long::longValue).sum() <= 100, "lag after reading: " + lag);
            BatchingProducer.sendMany(SERVERS, clicks, 500);
            var grown = LagInspector.lagByPartition(admin, group);
            check(grown.values().stream().mapToLong(Long::longValue).sum() >= 500, "lag with nobody reading: " + grown);

            step("Chapter 7: rebalance listener, new protocol, static member");
            var aware = new RebalanceAwareConsumer(SERVERS, clicks, "aware-" + RUN, "worker-1");
            runUntil(() -> aware.assigned.getCount() == 0, List.of(aware), aware::stop);
            check(aware.assigned.await(0, TimeUnit.SECONDS), "partitions assigned");

            step("Chapters 8 and 10: topics as code");
            TopicSetup.durableTopic(admin, "orders-" + RUN);
            TopicSetup.compactedTopic(admin, "customers-" + RUN);
            waitFor(() -> exists(admin, "orders-" + RUN));
            long offset = DurableProducer.send(producer, "orders-" + RUN, "order-1", "created").get();
            check(offset == 0, "durable write acknowledged");
            ClusterInspector.print(admin, "orders-" + RUN);

            step("Chapter 9: transactions");
            String shouted = topic(admin, "shouted", 3);
            var pipeline = new TransactionalPipeline(SERVERS, "orders-" + RUN, shouted, "tx-" + RUN);
            Set<String> out = ConcurrentHashMap.newKeySet();
            var reader = new GroupConsumer(SERVERS, shouted, "tx-reader-" + RUN, r -> out.add(r.value()));
            runUntil(() -> out.contains("CREATED"), List.of(pipeline, reader),
                () -> { pipeline.stop(); reader.stop(); });
            check(out.contains("CREATED"), "record came out of the transaction");

            step("Chapter 11: dead letters");
            String payments = topic(admin, "payments", 1);
            topicNamed(admin, payments + ".dlq", 1);
            DurableProducer.send(producer, payments, "a", "ok").get();
            DurableProducer.send(producer, payments, "b", "poison").get();
            DurableProducer.send(producer, payments, "c", "ok").get();
            var good = new AtomicInteger();
            Set<String> dead = ConcurrentHashMap.newKeySet();
            try (var raw = new KafkaProducer<byte[], byte[]>(Map.of(
                    "bootstrap.servers", SERVERS,
                    "key.serializer", ByteArraySerializer.class,
                    "value.serializer", ByteArraySerializer.class))) {
                var worker = new DeadLetterConsumer(SERVERS, payments, "pay-" + RUN, raw, (k, v) -> {
                    if (new String(v).equals("poison")) throw new IllegalArgumentException("cannot parse");
                    good.incrementAndGet();
                });
                var dlq = new GroupConsumer(SERVERS, payments + ".dlq", "dlq-" + RUN, r -> dead.add(r.value()));
                runUntil(() -> good.get() >= 2 && dead.contains("poison"), List.of(worker, dlq),
                    () -> { worker.stop(); dlq.stop(); });
            }
            check(good.get() == 2 && dead.contains("poison"), "poison pill parked, the rest processed");

            step("Chapter 12: share group");
            String jobs = topic(admin, "jobs", 1);
            String shareGroup = "share-" + RUN;
            admin.incrementalAlterConfigs(Map.of(
                new ConfigResource(ConfigResource.Type.GROUP, shareGroup),
                List.of(new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"),
                    AlterConfigOp.OpType.SET)))).all().get();
            for (int i = 0; i < 20; i++) DurableProducer.send(producer, jobs, null, "job-" + i).get();
            Set<String> doneJobs = ConcurrentHashMap.newKeySet();
            var failedOnce = new AtomicInteger();
            java.util.function.Consumer<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>> job = r -> {
                if (r.value().equals("job-7") && failedOnce.getAndIncrement() == 0) {
                    throw new SharedQueueWorker.TemporaryException();
                }
                doneJobs.add(r.value());
            };
            var w1 = new SharedQueueWorker(SERVERS, jobs, shareGroup, job);
            var w2 = new SharedQueueWorker(SERVERS, jobs, shareGroup, job);
            runUntil(() -> doneJobs.size() == 20, List.of(w1, w2), () -> { w1.stop(); w2.stop(); });
            check(doneJobs.size() == 20 && failedOnce.get() >= 2, "20 jobs done, the released one was redelivered");

            System.out.println("\nAll examples passed.");
        }
    }

    private static void step(String name) {
        System.out.println("\n== " + name);
    }

    private static void check(boolean ok, String what) {
        if (!ok) throw new AssertionError(what == null ? "check failed" : what);
        if (what != null) System.out.println("  ok  " + what);
    }

    private static String topic(Admin admin, String name, int partitions) throws Exception {
        return topicNamed(admin, name + "-" + RUN, partitions);
    }

    private static String topicNamed(Admin admin, String name, int partitions) throws Exception {
        admin.createTopics(List.of(new NewTopic(name, partitions, (short) 3))).all().get();
        waitFor(() -> exists(admin, name));
        return name;
    }

    /** True once every partition has a leader, so clients do not race topic creation. */
    private static boolean exists(Admin admin, String topic) {
        try {
            return admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic)
                .partitions().stream().allMatch(p -> p.leader() != null);
        } catch (Exception e) {
            return false;
        }
    }

    private static void waitFor(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(100);
    }

    private static void runUntil(BooleanSupplier condition, List<Runnable> workers, Runnable stop)
            throws InterruptedException {
        var threads = workers.stream().map(Thread::new).toList();
        threads.forEach(Thread::start);
        waitFor(condition);
        stop.run();
        for (var t : threads) t.join(30_000);
    }

    private RunAll() {}
}
