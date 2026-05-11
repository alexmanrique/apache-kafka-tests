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

import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates the behavioral differences between acks=0, acks=1 and acks=all.
 *
 * - acks=0: fire-and-forget, does not wait for broker acknowledgment.
 * - acks=1: waits for acknowledgment from the leader only.
 * - acks=all: waits for acknowledgment from the leader and all in-sync replicas.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 3,
        topics = {"test-acks"},
        brokerProperties = {
                "min.insync.replicas=1"
        }
)
class AcksComparisonTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    @DisplayName("acks=0 - Fire and forget: does not wait for broker acknowledgment")
    void acksZero_fireAndForget() throws Exception {
        KafkaProducer<String, String> producer = createProducer("0");

        long start = System.nanoTime();

        for (int i = 0; i < 100; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>("test-acks", "key-" + i, "mensaje-acks0-" + i);
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);

            System.out.printf("[acks=0] msg=%d offset=%d partition=%d%n",
                    i, metadata.offset(), metadata.partition());
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.printf("%n[acks=0] 100 messages sent in %d ms (fastest, least safe)%n%n", elapsed);

        producer.close();
    }

    @Test
    @DisplayName("acks=1 - Waits for leader acknowledgment only")
    void acksOne_leaderOnly() throws Exception {
        KafkaProducer<String, String> producer = createProducer("1");

        long start = System.nanoTime();

        for (int i = 0; i < 100; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>("test-acks", "key-" + i, "mensaje-acks1-" + i);
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);

            System.out.printf("[acks=1] msg=%d offset=%d partition=%d%n",
                    i, metadata.offset(), metadata.partition());
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.printf("%n[acks=1] 100 messages sent in %d ms (speed/safety balance)%n%n", elapsed);

        producer.close();
    }

    @Test
    @DisplayName("acks=all - Waits for leader + all in-sync replicas acknowledgment")
    void acksAll_fullReplication() throws Exception {
        KafkaProducer<String, String> producer = createProducer("all");

        long start = System.nanoTime();

        for (int i = 0; i < 100; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>("test-acks", "key-" + i, "mensaje-acksAll-" + i);
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);

            System.out.printf("[acks=all] msg=%d offset=%d partition=%d%n",
                    i, metadata.offset(), metadata.partition());
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.printf("%n[acks=all] 100 messages sent in %d ms (slowest, maximum safety)%n%n", elapsed);

        producer.close();
    }

    @Test
    @DisplayName("Timing comparison between the 3 acks modes")
    void compareAllAcksModes() throws Exception {
        int numMessages = 500;

        long timeAcks0 = measureSendTime("0", numMessages);
        long timeAcks1 = measureSendTime("1", numMessages);
        long timeAcksAll = measureSendTime("all", numMessages);

        System.out.println("\n========================================");
        System.out.println("  ACKS COMPARISON (" + numMessages + " messages)");
        System.out.println("========================================");
        System.out.printf("  acks=0   : %5d ms (fire-and-forget)%n", timeAcks0);
        System.out.printf("  acks=1   : %5d ms (leader confirms)%n", timeAcks1);
        System.out.printf("  acks=all : %5d ms (all replicas)%n", timeAcksAll);
        System.out.println("========================================");
        if (timeAcks0 > 0) {
            System.out.printf("  Ratio acks=1/acks=0   : %.2fx%n", (double) timeAcks1 / timeAcks0);
            System.out.printf("  Ratio acks=all/acks=0 : %.2fx%n", (double) timeAcksAll / timeAcks0);
        }
        System.out.println("========================================\n");
    }

    private long measureSendTime(String acks, int numMessages) throws Exception {
        KafkaProducer<String, String> producer = createProducer(acks);

        long start = System.nanoTime();
        for (int i = 0; i < numMessages; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>("test-acks", "key-" + i, "msg-" + acks + "-" + i);
            producer.send(record).get(5, TimeUnit.SECONDS);
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        producer.close();
        return elapsed;
    }

    private KafkaProducer<String, String> createProducer(String acks) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 0);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        return new KafkaProducer<>(props);
    }
}
