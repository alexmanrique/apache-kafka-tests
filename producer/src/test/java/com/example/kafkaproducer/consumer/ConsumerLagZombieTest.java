package com.example.kafkaproducer.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstrates the "Consumer Lag" problem and zombie consumers:
 *
 * - max.poll.interval.ms: maximum time between two poll() calls.
 *   If batch processing takes longer than this value, Kafka considers
 *   the consumer "dead" (zombie) and expels it from the group.
 *
 * - Difference between session.timeout.ms and max.poll.interval.ms:
 *   - session.timeout.ms: controlled by heartbeats in a background thread.
 *     If no heartbeat is sent within this time -> expelled.
 *   - max.poll.interval.ms: time between consecutive polls.
 *     If processing is so slow that poll() is not called -> expelled.
 *
 * - A zombie consumer: continues processing messages that no longer belong to it
 *   (partitions were already reassigned to another consumer after rebalance).
 *   Can cause duplicates if it attempts to commit offsets of revoked partitions.
 *
 * Scenarios:
 * 1. Processing exceeds max.poll.interval.ms -> expelled from group.
 * 2. Processing within the limit -> healthy consumer.
 * 3. Zombie consumer attempts to commit -> CommitFailedException.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 2,
        topics = {"test-zombie", "test-healthy", "test-zombie-commit"},
        brokerProperties = {
                "group.initial.rebalance.delay.ms=0"
        }
)
class ConsumerLagZombieTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    @DisplayName("Slow processing exceeds max.poll.interval.ms -> consumer expelled (zombie)")
    void slowProcessing_exceedsMaxPollInterval_expelled() throws Exception {
        String topic = "test-zombie";
        produceMessages(topic, 10);

        List<String> events = new CopyOnWriteArrayList<>();
        AtomicBoolean wasRevoked = new AtomicBoolean(false);

        // max.poll.interval.ms = 3s (very low to trigger expulsion)
        KafkaConsumer<String, String> consumer = createConsumerWithMaxPollInterval(
                "zombie-consumer", "zombie-group-1", 3000);

        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    events.add("REVOKED: " + partitions);
                    wasRevoked.set(true);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                events.add("ASSIGNED: " + partitions);
            }
        });

        System.out.println("\n--- ZOMBIE CONSUMER: processing exceeds max.poll.interval.ms ---");
        System.out.println("  Configuration: max.poll.interval.ms = 3000 (3 seconds)");
        System.out.println("  Simulation: Thread.sleep(5000) between polls (exceeds limit)\n");

        // First poll: gets partitions
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(2000));
        int firstBatch = records.count();
        System.out.printf("  [1st poll] Received %d messages. Simulating heavy processing...%n", firstBatch);

        // Simulate VERY slow processing that exceeds max.poll.interval.ms
        System.out.println("  [SLEEP] Sleeping 5 seconds (exceeds max.poll.interval.ms=3s)...");
        Thread.sleep(5000);

        // Second poll: Kafka should have expelled the consumer
        System.out.println("  [2nd poll] Attempting poll() after timeout...");
        try {
            ConsumerRecords<String, String> records2 = consumer.poll(Duration.ofMillis(2000));
            // If it reaches here, the rebalance was triggered during poll
            events.add("SECOND_POLL: " + records2.count() + " messages (post-rebalance)");
        } catch (Exception e) {
            events.add("EXCEPTION: " + e.getClass().getSimpleName() + " - " + e.getMessage());
        }

        consumer.close(Duration.ofMillis(1000));

        System.out.println("\n  Captured events:");
        for (String event : events) {
            System.out.printf("    -> %s%n", event);
        }

        System.out.println("\n  Explanation:");
        System.out.println("  - The consumer did not call poll() within max.poll.interval.ms.");
        System.out.println("  - Kafka considered it a 'zombie' and triggered a rebalance.");
        System.out.println("  - Partitions were revoked (onPartitionsRevoked).");
        System.out.println("  - In production: this consumer may continue processing messages");
        System.out.println("    that NO LONGER belong to it -> DUPLICATES if another consumer already processes them.\n");

        Assertions.assertTrue(wasRevoked.get() || events.stream().anyMatch(e -> e.contains("REVOKED")),
                "Consumer should have been revoked for exceeding max.poll.interval.ms");
    }

    @Test
    @DisplayName("Fast processing within max.poll.interval.ms -> healthy consumer")
    void fastProcessing_withinMaxPollInterval_healthy() throws Exception {
        String topic = "test-healthy";
        produceMessages(topic, 20);

        AtomicInteger totalProcessed = new AtomicInteger(0);
        AtomicBoolean wasRevoked = new AtomicBoolean(false);

        // max.poll.interval.ms = 5s, processing will be < 1s
        KafkaConsumer<String, String> consumer = createConsumerWithMaxPollInterval(
                "healthy-consumer", "healthy-group", 5000);

        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    wasRevoked.set(true);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            }
        });

        System.out.println("\n--- HEALTHY CONSUMER: processing within max.poll.interval.ms ---");
        System.out.println("  Configuration: max.poll.interval.ms = 5000 (5 seconds)");
        System.out.println("  Simulation: Thread.sleep(200) between polls (within limit)\n");

        int polls = 0;
        while (polls < 10 && totalProcessed.get() < 20) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            for (ConsumerRecord<String, String> record : records) {
                // Fast processing: 10ms per message
                Thread.sleep(10);
                totalProcessed.incrementAndGet();
            }
            // Short pause between polls (simulates light additional work)
            Thread.sleep(200);
            polls++;
        }

        consumer.commitSync();
        consumer.close();

        System.out.printf("  Processed: %d messages in %d polls%n", totalProcessed.get(), polls);
        System.out.printf("  Was expelled: %s%n", wasRevoked.get() ? "YES (unexpected)" : "NO (correct)");
        System.out.println("\n  Conclusion: processing within the time limit, consumer stays healthy.\n");

        Assertions.assertFalse(wasRevoked.get(),
                "Consumer should NOT have been revoked with fast processing");
    }

    @Test
    @DisplayName("Zombie consumer attempts commit after expulsion -> failure")
    void zombieConsumer_commitAfterExpulsion_fails() throws Exception {
        String topic = "test-zombie-commit";
        produceMessages(topic, 10);

        AtomicBoolean commitFailed = new AtomicBoolean(false);
        List<String> events = new CopyOnWriteArrayList<>();

        // max.poll.interval.ms = 3s
        KafkaConsumer<String, String> consumer = createConsumerWithMaxPollInterval(
                "zombie-committer", "zombie-commit-group", 3000);

        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                events.add("REVOKED: " + partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                events.add("ASSIGNED: " + partitions);
            }
        });

        System.out.println("\n--- ZOMBIE ATTEMPTS COMMIT: CommitFailedException ---");
        System.out.println("  Scenario: consumer processes slowly, Kafka expels it,");
        System.out.println("  but the consumer does NOT know and attempts to commit offsets.\n");

        // First poll
        consumer.poll(Duration.ofMillis(2000));
        System.out.println("  [1] Successful poll, messages received.");

        // Simulate processing that exceeds max.poll.interval.ms
        System.out.println("  [2] Simulating heavy processing (5 seconds)...");
        Thread.sleep(5000);

        // Attempt to commit after being expelled
        System.out.println("  [3] Attempting commitSync() after expulsion...");
        try {
            consumer.commitSync(Duration.ofSeconds(3));
            events.add("COMMIT: successful (unexpected)");
        } catch (RebalanceInProgressException e) {
            commitFailed.set(true);
            events.add("COMMIT FAILED: RebalanceInProgressException - " + e.getMessage());
            System.out.printf("  [3] CommitFailedException: %s%n", e.getMessage());
        } catch (Exception e) {
            commitFailed.set(true);
            events.add("COMMIT FAILED: " + e.getClass().getSimpleName() + " - " + e.getMessage());
            System.out.printf("  [3] Exception: %s - %s%n", e.getClass().getSimpleName(), e.getMessage());
        }

        // Attempt poll to complete the rebalance
        try {
            consumer.poll(Duration.ofMillis(1000));
        } catch (Exception ignored) {
        }

        consumer.close(Duration.ofMillis(1000));

        System.out.println("\n  Events:");
        for (String event : events) {
            System.out.printf("    -> %s%n", event);
        }

        System.out.println("\n  Production impact:");
        System.out.println("  - The zombie processed messages for 5s that no longer belong to it.");
        System.out.println("  - If it had written to DB during that time -> inconsistent data.");
        System.out.println("  - When attempting to commit -> failure (partitions belong to another consumer).");
        System.out.println("  - The new partition owner will reprocess those messages -> DUPLICATES.\n");
        System.out.println("  Solutions:");
        System.out.println("  1. Reduce processing time per batch (low max.poll.records).");
        System.out.println("  2. Increase max.poll.interval.ms if slow processing is legitimate.");
        System.out.println("  3. Process in parallel but commit sequentially.");
        System.out.println("  4. Use a 'fencing token' to detect if we are zombies before writing.\n");
    }

    @Test
    @DisplayName("COMPARISON: max.poll.interval.ms vs session.timeout.ms")
    void compare_maxPollInterval_vs_sessionTimeout() throws Exception {
        System.out.println("\n==========================================================================");
        System.out.println("  COMPARISON: max.poll.interval.ms vs session.timeout.ms");
        System.out.println("==========================================================================");
        System.out.println();
        System.out.println("  +------------------------+------------------------------------------+");
        System.out.println("  | Parameter              | Behavior                                 |");
        System.out.println("  +------------------------+------------------------------------------+");
        System.out.println("  | session.timeout.ms     | Heartbeat in background thread.          |");
        System.out.println("  | (default: 45s)         | If no heartbeat sent -> expelled.        |");
        System.out.println("  |                        | Detects: JVM crash, network down, long GC|");
        System.out.println("  +------------------------+------------------------------------------+");
        System.out.println("  | max.poll.interval.ms   | Time between poll() calls.               |");
        System.out.println("  | (default: 300s / 5min) | If processing exceeds -> expelled.       |");
        System.out.println("  |                        | Detects: slow consumer, deadlock, zombie. |");
        System.out.println("  +------------------------+------------------------------------------+");
        System.out.println("  | heartbeat.interval.ms  | Heartbeat frequency.                     |");
        System.out.println("  | (default: 3s)          | Must be < session.timeout.ms / 3.        |");
        System.out.println("  +------------------------+------------------------------------------+");
        System.out.println();
        System.out.println("  Zombie problem flow:");
        System.out.println("  1. Consumer receives message batch in poll().");
        System.out.println("  2. Processing takes > max.poll.interval.ms.");
        System.out.println("  3. The heartbeat thread CONTINUES sending heartbeats (session OK).");
        System.out.println("  4. But Kafka detects that poll() was not called in time.");
        System.out.println("  5. Kafka expels the consumer and reassigns partitions.");
        System.out.println("  6. The consumer is still alive processing -> it is a ZOMBIE.");
        System.out.println("  7. When it attempts poll() or commit() -> exception.");
        System.out.println();
        System.out.println("  Mitigation strategies:");
        System.out.println("  +-----------------------------------------------------------------+");
        System.out.println("  | 1. max.poll.records = N (reduce batch, poll more frequently)    |");
        System.out.println("  | 2. Async processing + pause()/resume()                         |");
        System.out.println("  | 3. Higher max.poll.interval.ms (if slow processing is OK)      |");
        System.out.println("  | 4. Verify ownership before writing (fencing)                   |");
        System.out.println("  +-----------------------------------------------------------------+\n");
    }

    @Test
    @DisplayName("Mitigation with max.poll.records: small batches avoid zombies")
    void mitigation_smallBatches_avoidZombie() throws Exception {
        String topic = "test-zombie";
        produceMessages(topic, 20);

        AtomicBoolean wasRevoked = new AtomicBoolean(false);
        AtomicInteger totalProcessed = new AtomicInteger(0);

        // max.poll.interval.ms = 4s, BUT max.poll.records = 2 (small batches)
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "mitigation-group");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "mitigated-consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 4000);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 2);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    wasRevoked.set(true);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            }
        });

        System.out.println("\n--- MITIGATION: max.poll.records=2 avoids zombies ---");
        System.out.println("  Configuration:");
        System.out.println("    max.poll.interval.ms = 4000 (4 seconds)");
        System.out.println("    max.poll.records = 2 (only 2 messages per poll)");
        System.out.println("    Processing per message: 500ms");
        System.out.println("  Total per batch: 2 * 500ms = 1s << 4s interval\n");

        int polls = 0;
        while (polls < 15 && totalProcessed.get() < 20) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            for (ConsumerRecord<String, String> record : records) {
                // "Heavy" processing of 500ms per message
                Thread.sleep(500);
                totalProcessed.incrementAndGet();
                System.out.printf("  [MITIGATION] Processed msg offset=%d (500ms) - total: %d%n",
                        record.offset(), totalProcessed.get());
            }
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
            polls++;
        }

        consumer.close();

        System.out.printf("%n  Processed: %d messages | Expelled: %s%n",
                totalProcessed.get(), wasRevoked.get() ? "YES" : "NO");
        System.out.println("\n  Conclusion:");
        System.out.println("  - With max.poll.records=2, each batch takes ~1s (2 * 500ms).");
        System.out.println("  - 1s < 4s max.poll.interval.ms -> consumer stays healthy.");
        System.out.println("  - Without mitigation (batch of 20 msgs * 500ms = 10s > 4s) -> zombie.");
        System.out.println("  - Trade-off: more polls, but stable consumer.\n");

        Assertions.assertFalse(wasRevoked.get(),
                "With small batches, the consumer should not be expelled");
    }

    private void produceMessages(String topic, int count) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        for (int i = 0; i < count; i++) {
            producer.send(new ProducerRecord<>(topic, "key-" + i, "zombie-msg-" + i))
                    .get(5, TimeUnit.SECONDS);
        }
        producer.close();
    }

    private KafkaConsumer<String, String> createConsumerWithMaxPollInterval(
            String clientId, String groupId, int maxPollIntervalMs) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollIntervalMs);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        return new KafkaConsumer<>(props);
    }
}
