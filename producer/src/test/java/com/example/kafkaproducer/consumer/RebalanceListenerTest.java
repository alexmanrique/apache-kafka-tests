package com.example.kafkaproducer.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Demonstrates rebalancing behavior in consumer groups:
 *
 * - When a consumer joins or leaves a group, Kafka triggers a rebalance.
 * - During rebalance, partitions are redistributed among active consumers.
 * - ConsumerRebalanceListener allows reacting before (onPartitionsRevoked) and after (onPartitionsAssigned).
 * - Key pattern: commitSync() in onPartitionsRevoked to save progress
 *   before the partition is reassigned to another consumer.
 *
 * Scenarios:
 * 1. A single consumer -> owns all partitions.
 * 2. A second consumer joins -> rebalance, partitions are split.
 * 3. A consumer dies -> rebalance, partitions are reassigned to the survivor.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 4,
        topics = {"test-rebalance"},
        brokerProperties = {
                "group.initial.rebalance.delay.ms=0"
        }
)
class RebalanceListenerTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    private static final String TOPIC = "test-rebalance";
    private static final String GROUP_ID = "rebalance-group";

    @Test
    @DisplayName("ConsumerRebalanceListener: commitSync in onPartitionsRevoked before rebalance")
    void rebalanceListener_commitsOnRevoke() throws Exception {
        produceMessages(40);

        List<String> events = new CopyOnWriteArrayList<>();
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        KafkaConsumer<String, String> consumer = createConsumer("consumer-1");

        ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                // Called BEFORE Kafka takes partitions away from this consumer.
                // We must commit here to save progress.
                if (!partitions.isEmpty() && !currentOffsets.isEmpty()) {
                    System.out.printf("  [REVOKED] Partitions revoked: %s%n", partitions);
                    System.out.println("  [REVOKED] Executing commitSync() to save offsets...");
                    consumer.commitSync(currentOffsets);
                    events.add("REVOKED-COMMIT:" + partitions);
                    System.out.println("  [REVOKED] Offsets committed successfully before losing partitions.");
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                // Called AFTER Kafka assigns new partitions to this consumer.
                System.out.printf("  [ASSIGNED] Partitions assigned: %s%n", partitions);
                events.add("ASSIGNED:" + partitions);
            }
        };

        consumer.subscribe(List.of(TOPIC), listener);

        System.out.println("\n--- REBALANCE LISTENER: commitSync in onPartitionsRevoked ---");
        System.out.println("  First poll() triggers initial partition assignment.\n");

        int processed = 0;
        for (int i = 0; i < 5; i++) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                processed++;
                currentOffsets.put(
                        new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1)
                );
            }
        }

        consumer.close();

        System.out.printf("%n  Messages processed: %d%n", processed);
        System.out.println("  Captured events:");
        for (String event : events) {
            System.out.printf("    - %s%n", event);
        }
        System.out.println("\n  On consumer close, onPartitionsRevoked fires -> commitSync.");
        System.out.println("  This ensures the next consumer receiving the partition");
        System.out.println("  starts from where this one left off, without duplicates.\n");
    }

    @Test
    @DisplayName("Rebalance when second consumer joins: partitions are redistributed")
    void rebalance_secondConsumerJoins() throws Exception {
        produceMessages(40);

        List<String> consumer1Events = new CopyOnWriteArrayList<>();
        List<String> consumer2Events = new CopyOnWriteArrayList<>();
        CountDownLatch consumer2Assigned = new CountDownLatch(1);
        AtomicBoolean consumer1Running = new AtomicBoolean(true);

        // Consumer 1: starts first and gets all partitions
        Thread thread1 = new Thread(() -> {
            KafkaConsumer<String, String> c1 = createConsumer("consumer-1-rebal");
            Map<TopicPartition, OffsetAndMetadata> offsets1 = new HashMap<>();

            c1.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty() && !offsets1.isEmpty()) {
                        consumer1Events.add("REVOKED:" + partitions.size() + " partitions");
                        c1.commitSync(offsets1);
                        consumer1Events.add("COMMIT-ON-REVOKE: offsets saved");
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    consumer1Events.add("ASSIGNED:" + partitions.size() + " partitions");
                }
            });

            while (consumer1Running.get()) {
                ConsumerRecords<String, String> records = c1.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> r : records) {
                    offsets1.put(
                            new TopicPartition(r.topic(), r.partition()),
                            new OffsetAndMetadata(r.offset() + 1)
                    );
                }
            }
            c1.close();
            consumer1Events.add("CLOSED");
        }, "consumer-1-thread");

        // Consumer 2: starts later and triggers rebalance
        Thread thread2 = new Thread(() -> {
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                return;
            }

            KafkaConsumer<String, String> c2 = createConsumer("consumer-2-rebal");

            c2.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    consumer2Events.add("REVOKED:" + partitions.size() + " partitions");
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    consumer2Events.add("ASSIGNED:" + partitions.size() + " partitions");
                    consumer2Assigned.countDown();
                }
            });

            for (int i = 0; i < 10; i++) {
                c2.poll(Duration.ofMillis(500));
            }
            c2.close();
            consumer2Events.add("CLOSED");
        }, "consumer-2-thread");

        System.out.println("\n--- REBALANCE: second consumer joins the group ---");
        System.out.println("  1. Consumer-1 starts -> gets all 4 partitions.");
        System.out.println("  2. Consumer-2 joins -> rebalance -> partitions redistributed.");
        System.out.println("  3. onPartitionsRevoked on Consumer-1: commitSync() to save progress.\n");

        thread1.start();
        thread2.start();

        boolean assigned = consumer2Assigned.await(15, TimeUnit.SECONDS);
        Thread.sleep(1000);

        consumer1Running.set(false);
        thread1.join(5000);
        thread2.join(5000);

        System.out.println("  Consumer-1 events:");
        for (String e : consumer1Events) {
            System.out.printf("    -> %s%n", e);
        }
        System.out.println("\n  Consumer-2 events:");
        for (String e : consumer2Events) {
            System.out.printf("    -> %s%n", e);
        }

        System.out.printf("%n  Consumer-2 received partitions: %s%n", assigned ? "YES" : "NO (timeout)");
        System.out.println("\n  Conclusion:");
        System.out.println("  - When consumer-2 joined, Kafka revoked partitions from consumer-1.");
        System.out.println("  - onPartitionsRevoked allowed commitSync() before reassignment.");
        System.out.println("  - Consumer-2 can continue from the committed offset without duplicates.\n");
    }

    @Test
    @DisplayName("Rebalance when consumer dies: its partitions are reassigned to the survivor")
    void rebalance_consumerDies_partitionsReassigned() throws Exception {
        produceMessages(40);

        List<String> survivorEvents = new CopyOnWriteArrayList<>();
        CountDownLatch bothAssigned = new CountDownLatch(2);
        CountDownLatch reassignmentDone = new CountDownLatch(1);
        AtomicBoolean survivorRunning = new AtomicBoolean(true);

        // "Victim" consumer: will join and then die
        Thread victimThread = new Thread(() -> {
            KafkaConsumer<String, String> victim = createConsumerWithShortSession("victim");

            victim.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        bothAssigned.countDown();
                    }
                }
            });

            // Do some polls then die abruptly (no clean close)
            for (int i = 0; i < 5; i++) {
                victim.poll(Duration.ofMillis(500));
            }
            // Simulate abrupt death: close without commit
            victim.close(Duration.ofMillis(0));
        }, "victim-thread");

        // "Survivor" consumer: will detect that the victim died
        Thread survivorThread = new Thread(() -> {
            KafkaConsumer<String, String> survivor = createConsumerWithShortSession("survivor");

            survivor.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        survivorEvents.add("REVOKED:" + partitions.size() + " partitions");
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    survivorEvents.add("ASSIGNED:" + partitions.size() + " partitions");
                    if (!partitions.isEmpty()) {
                        bothAssigned.countDown();
                    }
                    // If we get all 4 partitions, the victim is already dead
                    if (partitions.size() == 4) {
                        reassignmentDone.countDown();
                    }
                }
            });

            while (survivorRunning.get()) {
                survivor.poll(Duration.ofMillis(500));
            }
            survivor.close();
            survivorEvents.add("CLOSED");
        }, "survivor-thread");

        System.out.println("\n--- REBALANCE: consumer dies -> partitions reassigned ---");
        System.out.println("  1. Two consumers join -> each gets ~2 partitions.");
        System.out.println("  2. The 'victim' dies abruptly.");
        System.out.println("  3. After session.timeout, Kafka detects the death.");
        System.out.println("  4. Rebalance: the survivor gets ALL partitions.\n");

        survivorThread.start();
        Thread.sleep(500);
        victimThread.start();

        bothAssigned.await(15, TimeUnit.SECONDS);
        System.out.println("  Both consumers assigned. Waiting for victim death...");

        victimThread.join(10000);
        System.out.println("  Victim dead. Waiting for reassignment...");

        boolean reassigned = reassignmentDone.await(20, TimeUnit.SECONDS);

        survivorRunning.set(false);
        survivorThread.join(5000);

        System.out.println("\n  Survivor events:");
        for (String e : survivorEvents) {
            System.out.printf("    -> %s%n", e);
        }

        System.out.printf("%n  Reassignment completed: %s%n", reassigned ? "YES" : "NO (timeout)");
        System.out.println("\n  Conclusion:");
        System.out.println("  - When a consumer dies, Kafka waits session.timeout.ms.");
        System.out.println("  - Then triggers rebalance and reassigns orphaned partitions.");
        System.out.println("  - Low session.timeout.ms = fast detection, but more false positives.");
        System.out.println("  - The survivor may have to reprocess messages if the victim");
        System.out.println("    did not commitSync() before dying (hence the importance of the listener).\n");
    }

    @Test
    @DisplayName("Full ConsumerRebalanceListener implementation")
    void fullRebalanceListenerImplementation() throws Exception {
        produceMessages(20);

        List<String> log = new ArrayList<>();

        KafkaConsumer<String, String> consumer = createConsumer("full-listener");
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        // Complete listener with both methods implemented
        ConsumerRebalanceListener robustListener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                // Called BEFORE reassignment. Last moment to save offsets.
                log.add("onPartitionsRevoked: " + partitions);
                if (!currentOffsets.isEmpty()) {
                    try {
                        consumer.commitSync(currentOffsets);
                        log.add("  -> commitSync() successful for offsets: " + currentOffsets);
                    } catch (Exception e) {
                        log.add("  -> commitSync() FAILED: " + e.getMessage());
                    }
                    currentOffsets.clear();
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                // Called AFTER assignment. We can read the current position.
                log.add("onPartitionsAssigned: " + partitions);
                for (TopicPartition tp : partitions) {
                    long position = consumer.position(tp);
                    log.add("  -> Current position at " + tp + ": offset=" + position);
                }
            }
        };

        consumer.subscribe(List.of(TOPIC), robustListener);

        System.out.println("\n--- FULL ConsumerRebalanceListener IMPLEMENTATION ---\n");

        int processed = 0;
        for (int i = 0; i < 10; i++) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                processed++;
                currentOffsets.put(
                        new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1)
                );
            }
            if (!records.isEmpty()) {
                consumer.commitAsync();
            }
        }

        // On close, onPartitionsRevoked is triggered
        consumer.close();

        System.out.println("  Listener events:");
        for (String entry : log) {
            System.out.printf("    %s%n", entry);
        }

        System.out.printf("%n  Messages processed: %d%n", processed);
        System.out.println("\n  Key pattern for interviews:");
        System.out.println("  +---------------------------------------------------------+");
        System.out.println("  | onPartitionsRevoked(partitions):                        |");
        System.out.println("  |   -> commitSync(currentOffsets)  // save progress       |");
        System.out.println("  |   -> clean local state (caches, buffers, etc.)          |");
        System.out.println("  |                                                         |");
        System.out.println("  | onPartitionsAssigned(partitions):                       |");
        System.out.println("  |   -> load state (seek to offset saved in DB, etc.)      |");
        System.out.println("  |   -> initialize resources for new partitions            |");
        System.out.println("  +---------------------------------------------------------+\n");
    }

    private void produceMessages(int count) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        for (int i = 0; i < count; i++) {
            producer.send(new ProducerRecord<>(TOPIC, "key-" + i, "rebalance-msg-" + i))
                    .get(5, TimeUnit.SECONDS);
        }
        producer.close();
    }

    private KafkaConsumer<String, String> createConsumer(String clientId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 30000);
        return new KafkaConsumer<>(props);
    }

    private KafkaConsumer<String, String> createConsumerWithShortSession(String clientId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID + "-death-test");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Short session timeout for fast death detection
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 2000);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 10000);
        return new KafkaConsumer<>(props);
    }
}
