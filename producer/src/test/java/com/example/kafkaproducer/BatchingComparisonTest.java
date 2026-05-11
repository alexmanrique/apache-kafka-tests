package com.example.kafkaproducer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstrates the impact of batching in Kafka:
 *
 * - linger.ms=0, batch.size=0: no batching, each message is sent individually.
 * - linger.ms=0, batch.size=16KB (default): groups messages that arrive before the actual send().
 * - linger.ms=5, batch.size=16KB: waits up to 5ms to group more messages.
 * - linger.ms=50, batch.size=64KB: waits longer and groups into larger batches.
 *
 * Key concept: linger.ms adds deliberate latency so that more messages
 * fall into the same batch, reducing network requests and improving throughput.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 3,
        topics = {"test-batching"},
        brokerProperties = {
                "num.io.threads=4",
                "num.network.threads=4"
        }
)
class BatchingComparisonTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    private static final int NUM_MESSAGES = 5000;
    private static final String TOPIC = "test-batching";

    @Test
    @DisplayName("No batching: linger.ms=0, batch.size=0 (each message is a network request)")
    void noBatching() throws Exception {
        Result result = sendBurst(0, 0);

        System.out.println("\n--- NO BATCHING (linger.ms=0, batch.size=0) ---");
        System.out.printf("  Messages sent     : %d%n", NUM_MESSAGES);
        System.out.printf("  Total time        : %d ms%n", result.elapsedMs);
        System.out.printf("  Throughput        : %.0f msg/s%n", result.throughput());
        System.out.printf("  Actual batches    : %d (~1 msg per batch)%n", result.batchCount);
        System.out.println();
    }

    @Test
    @DisplayName("Default batch: linger.ms=0, batch.size=16384")
    void defaultBatching() throws Exception {
        Result result = sendBurst(0, 16384);

        System.out.println("\n--- DEFAULT BATCH (linger.ms=0, batch.size=16KB) ---");
        System.out.printf("  Messages sent     : %d%n", NUM_MESSAGES);
        System.out.printf("  Total time        : %d ms%n", result.elapsedMs);
        System.out.printf("  Throughput        : %.0f msg/s%n", result.throughput());
        System.out.printf("  Actual batches    : %d (%.1f msg/batch avg)%n",
                result.batchCount, (double) NUM_MESSAGES / result.batchCount);
        System.out.println();
    }

    @Test
    @DisplayName("Linger 5ms: linger.ms=5, batch.size=16384")
    void lingerSmall() throws Exception {
        Result result = sendBurst(5, 16384);

        System.out.println("\n--- LINGER 5ms (linger.ms=5, batch.size=16KB) ---");
        System.out.printf("  Messages sent     : %d%n", NUM_MESSAGES);
        System.out.printf("  Total time        : %d ms%n", result.elapsedMs);
        System.out.printf("  Throughput        : %.0f msg/s%n", result.throughput());
        System.out.printf("  Actual batches    : %d (%.1f msg/batch avg)%n",
                result.batchCount, (double) NUM_MESSAGES / result.batchCount);
        System.out.println();
    }

    @Test
    @DisplayName("Linger 50ms + large batch: linger.ms=50, batch.size=65536")
    void lingerLargeBatch() throws Exception {
        Result result = sendBurst(50, 65536);

        System.out.println("\n--- LINGER 50ms + LARGE BATCH (linger.ms=50, batch.size=64KB) ---");
        System.out.printf("  Messages sent     : %d%n", NUM_MESSAGES);
        System.out.printf("  Total time        : %d ms%n", result.elapsedMs);
        System.out.printf("  Throughput        : %.0f msg/s%n", result.throughput());
        System.out.printf("  Actual batches    : %d (%.1f msg/batch avg)%n",
                result.batchCount, (double) NUM_MESSAGES / result.batchCount);
        System.out.println();
    }

    @Test
    @DisplayName("FULL COMPARISON of batching configurations")
    void compareAllBatchingModes() throws Exception {
        // Warmup
        sendBurst(0, 16384);

        Result noBatch = sendBurst(0, 0);
        Result defaultBatch = sendBurst(0, 16384);
        Result linger5 = sendBurst(5, 16384);
        Result linger10 = sendBurst(10, 32768);
        Result linger50 = sendBurst(50, 65536);

        System.out.println("\n==========================================================================");
        System.out.println("  BATCHING COMPARISON (" + NUM_MESSAGES + " messages)");
        System.out.println("==========================================================================");
        System.out.printf("  %-40s %7s %10s %8s %10s%n",
                "Configuration", "Time", "Throughput", "Batches", "Msg/Batch");
        System.out.println("--------------------------------------------------------------------------");
        printRow("linger=0ms,  batch=0 (no batch)", noBatch);
        printRow("linger=0ms,  batch=16KB (default)", defaultBatch);
        printRow("linger=5ms,  batch=16KB", linger5);
        printRow("linger=10ms, batch=32KB", linger10);
        printRow("linger=50ms, batch=64KB", linger50);
        System.out.println("==========================================================================");
        System.out.println("\n  Conclusions:");
        System.out.println("  - No batch: maximum network requests, worst throughput.");
        System.out.println("  - linger.ms > 0: producer waits to group, fewer requests, better throughput.");
        System.out.println("  - Larger batch.size: allows bigger batches if enough messages are available.");
        System.out.println("  - Trade-off: more linger = more latency per individual message,");
        System.out.println("    but more messages per batch = less network load and better compression.\n");
    }

    private void printRow(String label, Result r) {
        System.out.printf("  %-40s %5d ms %8.0f/s %8d %9.1f%n",
                label, r.elapsedMs, r.throughput(), r.batchCount,
                (double) NUM_MESSAGES / r.batchCount);
    }

    /**
     * Sends a burst of messages asynchronously (fire-and-forget from the main thread)
     * to simulate high load, which is when batching really shows its effect.
     */
    private Result sendBurst(int lingerMs, int batchSize) throws Exception {
        KafkaProducer<String, String> producer = createProducer(lingerMs, batchSize);
        AtomicInteger batchCount = new AtomicInteger(0);
        List<Future<RecordMetadata>> futures = new ArrayList<>(NUM_MESSAGES);

        long start = System.nanoTime();

        for (int i = 0; i < NUM_MESSAGES; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC, "key-" + i, "payload-batching-test-" + i);

            futures.add(producer.send(record, (metadata, ex) -> {
                if (ex == null) {
                    batchCount.incrementAndGet();
                }
            }));
        }

        for (Future<RecordMetadata> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        producer.close();

        return new Result(elapsed, batchCount.get());
    }

    private KafkaProducer<String, String> createProducer(int lingerMs, int batchSize) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        return new KafkaProducer<>(props);
    }

    private record Result(long elapsedMs, int batchCount) {
        double throughput() {
            return elapsedMs > 0 ? (double) NUM_MESSAGES / elapsedMs * 1000 : 0;
        }
    }
}
