package com.example.kafkaproducer.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstrates advanced offset management in Kafka consumers:
 *
 * - Auto-commit disabled (enable.auto.commit=false)
 * - commitAsync() for performance during normal processing
 * - commitSync() in finally block to guarantee the last commit
 * - Difference between at-most-once, at-least-once and the combined pattern
 *
 * Key concepts:
 * - The offset is the position of the NEXT message to read.
 * - commitSync() blocks until the broker confirms the commit.
 * - commitAsync() does not block, but can fail silently.
 * - The robust pattern: commitAsync() in the loop + commitSync() on close.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {
                "test-offset-auto",
                "test-offset-manual-sync",
                "test-offset-manual-async",
                "test-offset-combined",
                "test-offset-at-most-once",
                "test-offset-at-least-once"
        }
)
class OffsetManagementTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    @DisplayName("Auto-commit: consumer commits automatically (risk of message loss)")
    void autoCommit_riskyDefault() throws Exception {
        String topic = "test-offset-auto";
        produceMessages(topic, 20);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 100);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-auto-commit");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- AUTO-COMMIT (enable.auto.commit=true) ---");
        System.out.println("  Risk: if the app crashes AFTER auto-commit but BEFORE processing,");
        System.out.println("  those messages are lost (unintentional at-most-once).\n");

        int processed = 0;
        int polls = 0;
        while (polls < 10 && processed < 20) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                processed++;
                System.out.printf("  [AUTO] offset=%d value=%s (auto-committed in background)%n",
                        record.offset(), record.value());
            }
            polls++;
        }

        consumer.close();
        System.out.printf("%n  Processed: %d messages. Offsets auto-committed.%n", processed);
        System.out.println("  Warning: if we crash between commit and processing -> message lost.\n");
    }

    @Test
    @DisplayName("commitSync(): blocks until offset is confirmed (safe but slow)")
    void manualCommitSync_safe() throws Exception {
        String topic = "test-offset-manual-sync";
        produceMessages(topic, 15);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-sync");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- SYNCHRONOUS COMMIT (commitSync) ---");
        System.out.println("  Blocks the thread until the broker confirms the commit.");
        System.out.println("  Safe but adds latency on each poll iteration.\n");

        int processed = 0;
        int polls = 0;
        long totalCommitTime = 0;

        while (polls < 10 && processed < 15) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                processMessage(record);
                processed++;
            }

            if (!records.isEmpty()) {
                // Synchronous commit AFTER processing the entire batch
                long start = System.nanoTime();
                consumer.commitSync();
                long commitMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                totalCommitTime += commitMs;
                System.out.printf("  [SYNC] commitSync() took %d ms (blocks thread)%n", commitMs);
            }
            polls++;
        }

        consumer.close();
        System.out.printf("%n  Processed: %d | Total commit time: %d ms%n", processed, totalCommitTime);
        System.out.println("  Guarantee: if committed, the message was already processed (at-least-once).\n");
    }

    @Test
    @DisplayName("commitAsync(): non-blocking, better throughput, but may lose commits")
    void manualCommitAsync_fast() throws Exception {
        String topic = "test-offset-manual-async";
        produceMessages(topic, 15);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-async");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- ASYNCHRONOUS COMMIT (commitAsync) ---");
        System.out.println("  Non-blocking, consumer continues processing immediately.");
        System.out.println("  Risk: if commit fails, it is not retried (out-of-order offsets).\n");

        AtomicInteger successCommits = new AtomicInteger(0);
        AtomicInteger failedCommits = new AtomicInteger(0);
        int processed = 0;
        int polls = 0;

        while (polls < 10 && processed < 15) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                processMessage(record);
                processed++;
            }

            if (!records.isEmpty()) {
                // Async commit with callback to observe result
                consumer.commitAsync((offsets, exception) -> {
                    if (exception == null) {
                        successCommits.incrementAndGet();
                    } else {
                        failedCommits.incrementAndGet();
                        System.out.printf("  [ASYNC] Commit FAILED: %s%n", exception.getMessage());
                    }
                });
            }
            polls++;
        }

        Thread.sleep(500);
        consumer.close();

        System.out.printf("%n  Processed: %d | Successful commits: %d | Failed commits: %d%n",
                processed, successCommits.get(), failedCommits.get());
        System.out.println("  Warning: if a commit fails, it is NOT retried (could reorder offsets).\n");
    }

    @Test
    @DisplayName("ROBUST PATTERN: commitAsync in loop + commitSync in finally")
    void combinedPattern_robust() throws Exception {
        String topic = "test-offset-combined";
        produceMessages(topic, 30);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-combined");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- ROBUST PATTERN: commitAsync() + commitSync() in finally ---");
        System.out.println("  Strategy:");
        System.out.println("  1. commitAsync() on each poll iteration -> performance");
        System.out.println("  2. commitSync() in finally/shutdown -> last offset guarantee\n");

        int processed = 0;
        int polls = 0;
        AtomicInteger asyncCommits = new AtomicInteger(0);

        try {
            while (polls < 15 && processed < 30) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record);
                    processed++;
                }

                if (!records.isEmpty()) {
                    // In normal loop: commitAsync to avoid blocking
                    consumer.commitAsync((offsets, ex) -> {
                        if (ex != null) {
                            System.out.printf("  [COMBINED] commitAsync failed: %s (will recover in finally)%n",
                                    ex.getMessage());
                        } else {
                            asyncCommits.incrementAndGet();
                        }
                    });
                }
                polls++;
            }
        } finally {
            // On close: commitSync to ensure the last offset is saved
            try {
                System.out.println("\n  [FINALLY] Executing commitSync() to ensure last offset...");
                consumer.commitSync(Duration.ofSeconds(5));
                System.out.println("  [FINALLY] Last offset committed successfully.");
            } catch (Exception e) {
                System.out.printf("  [FINALLY] commitSync failed: %s%n", e.getMessage());
            }
            consumer.close();
        }

        System.out.printf("%n  Processed: %d | Successful async commits: %d%n", processed, asyncCommits.get());
        System.out.println("  The commitSync in finally guarantees the last progress is not lost.");
        System.out.println("  If the app shuts down cleanly (SIGTERM), the offset is saved.\n");
    }

    @Test
    @DisplayName("At-most-once: commit BEFORE processing (may lose messages)")
    void atMostOnce_commitBeforeProcess() throws Exception {
        String topic = "test-offset-at-most-once";
        produceMessages(topic, 10);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-at-most-once");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- AT-MOST-ONCE: commit BEFORE processing ---");
        System.out.println("  If we crash after commit but before processing -> message LOST.\n");

        int processed = 0;
        int polls = 0;

        while (polls < 10 && processed < 10) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

            if (!records.isEmpty()) {
                // FIRST commit
                consumer.commitSync();
                System.out.println("  [AT-MOST-ONCE] Offset committed BEFORE processing");

                // THEN process (if crash here, message is lost)
                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record);
                    processed++;
                }
            }
            polls++;
        }

        consumer.close();
        System.out.printf("%n  Processed: %d%n", processed);
        System.out.println("  Dangerous pattern: guarantees you NEVER reprocess, but may lose messages.\n");
    }

    @Test
    @DisplayName("At-least-once: commit AFTER processing (may duplicate messages)")
    void atLeastOnce_commitAfterProcess() throws Exception {
        String topic = "test-offset-at-least-once";
        produceMessages(topic, 10);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-at-least-once");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- AT-LEAST-ONCE: commit AFTER processing ---");
        System.out.println("  If we crash after processing but before commit -> message DUPLICATED.\n");

        int processed = 0;
        int polls = 0;

        while (polls < 10 && processed < 10) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

            if (!records.isEmpty()) {
                // FIRST process
                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record);
                    processed++;
                }

                // THEN commit (if crash here, will reprocess on restart)
                consumer.commitSync();
                System.out.println("  [AT-LEAST-ONCE] Offset committed AFTER processing");
            }
            polls++;
        }

        consumer.close();
        System.out.printf("%n  Processed: %d%n", processed);
        System.out.println("  Guarantees you never lose messages, but may reprocess.");
        System.out.println("  -> Your business logic must be IDEMPOTENT.\n");
    }

    @Test
    @DisplayName("Per-partition commit: granular progress control")
    void commitPerPartition_granular() throws Exception {
        String topic = "test-offset-combined";
        produceMessages(topic, 20);

        Properties props = consumerProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-per-partition-" + UUID.randomUUID());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));

        System.out.println("\n--- PER-PARTITION COMMIT (granular control) ---");
        System.out.println("  We commit the offset of each partition individually.");
        System.out.println("  Useful when processing partitions at different speeds.\n");

        int processed = 0;
        int polls = 0;

        while (polls < 10 && processed < 20) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

            for (TopicPartition partition : records.partitions()) {
                List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                for (ConsumerRecord<String, String> record : partitionRecords) {
                    processMessage(record);
                    processed++;
                }

                // Commit the offset for THIS specific partition
                long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                // The offset to commit is the NEXT one after the last processed
                Map<TopicPartition, OffsetAndMetadata> offsetToCommit = Map.of(
                        partition, new OffsetAndMetadata(lastOffset + 1)
                );
                consumer.commitSync(offsetToCommit);
                System.out.printf("  [PER-PARTITION] partition=%d -> committed offset=%d%n",
                        partition.partition(), lastOffset + 1);
            }
            polls++;
        }

        consumer.close();
        System.out.printf("%n  Processed: %d%n", processed);
        System.out.println("  Each partition is committed independently.");
        System.out.println("  If one partition fails, the others are not affected.\n");
    }

    private void processMessage(ConsumerRecord<String, String> record) {
        System.out.printf("    -> Processing: partition=%d offset=%d key=%s value=%s%n",
                record.partition(), record.offset(), record.key(), record.value());
    }

    private void produceMessages(String topic, int count) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        for (int i = 0; i < count; i++) {
            producer.send(new ProducerRecord<>(topic, "key-" + i, "msg-" + i)).get(5, TimeUnit.SECONDS);
        }
        producer.close();
    }

    private Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }
}
