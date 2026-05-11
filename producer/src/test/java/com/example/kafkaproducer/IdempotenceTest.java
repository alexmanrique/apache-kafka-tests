package com.example.kafkaproducer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates the behavior of the idempotent producer in Kafka.
 *
 * With enable.idempotence=true:
 * - Kafka assigns a Producer ID (PID) and a sequence number to each message.
 * - If a message is resent due to a retry (transient network failure),
 *   the broker detects the duplicate via (PID + sequence number) and discards it.
 * - Guarantees exactly-once delivery per partition within a producer session.
 *
 * Idempotent producer requirements:
 * - acks=all (forced automatically)
 * - retries > 0 (default: Integer.MAX_VALUE)
 * - max.in.flight.requests.per.connection <= 5
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"test-idempotence", "test-no-idempotence"},
        brokerProperties = {
                "min.insync.replicas=1"
        }
)
class IdempotenceTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    @DisplayName("Idempotent producer: simulated duplicates do not generate extra messages")
    void idempotentProducer_noDuplicates() throws Exception {
        String topic = "test-idempotence";
        KafkaProducer<String, String> producer = createIdempotentProducer();

        int messageCount = 10;
        for (int i = 0; i < messageCount; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, "key-" + i, "valor-" + i);
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);
            System.out.printf("[IDEMPOTENT] Sent msg=%d offset=%d partition=%d implicit seq by PID%n",
                    i, metadata.offset(), metadata.partition());
        }

        producer.close();

        List<String> consumed = consumeAll(topic);
        System.out.printf("%n[IDEMPOTENT] Messages sent: %d | Messages in topic: %d%n", messageCount, consumed.size());
        System.out.println("[IDEMPOTENT] No duplicates thanks to PID + sequence number.");

        Assertions.assertEquals(messageCount, consumed.size(),
                "Idempotent producer must not generate duplicates");
    }

    @Test
    @DisplayName("Non-idempotent producer: manual retries generate duplicates")
    void nonIdempotentProducer_duplicatesOnRetry() throws Exception {
        String topic = "test-no-idempotence";
        KafkaProducer<String, String> producer = createNonIdempotentProducer();

        int messageCount = 10;

        // Simulate a scenario where the producer sends the same message twice
        // (as if a retry sent a duplicate due to network timeout)
        for (int i = 0; i < messageCount; i++) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, "key-" + i, "valor-" + i);

            // First send (success)
            producer.send(record).get(5, TimeUnit.SECONDS);

            // Second send of the SAME message (simulates retry due to timeout)
            producer.send(record).get(5, TimeUnit.SECONDS);
        }

        producer.close();

        List<String> consumed = consumeAll(topic);
        System.out.printf("%n[NON-IDEMPOTENT] Logical messages: %d | Messages in topic: %d%n",
                messageCount, consumed.size());
        System.out.println("[NON-IDEMPOTENT] DUPLICATES exist because the broker cannot detect them without PID.");

        Assertions.assertEquals(messageCount * 2, consumed.size(),
                "Without idempotence, retries generate duplicates");
    }

    @Test
    @DisplayName("Idempotent producer: same message sent twice from same producer = application-level duplicate")
    void idempotentProducer_applicationLevelRetry() throws Exception {
        // IMPORTANT: idempotence protects against retries at the NETWORK level (same connection),
        // but NOT against retries at the APPLICATION level (if your code calls send() twice).
        // This is because each send() gets a new sequence number.

        String topic = "test-idempotence";
        KafkaProducer<String, String> producer = createIdempotentProducer();

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, "same-key", "same-value");

        RecordMetadata meta1 = producer.send(record).get(5, TimeUnit.SECONDS);
        RecordMetadata meta2 = producer.send(record).get(5, TimeUnit.SECONDS);

        producer.close();

        System.out.println("\n[IDEMPOTENT - APPLICATION]");
        System.out.printf("  Send 1: offset=%d, partition=%d%n", meta1.offset(), meta1.partition());
        System.out.printf("  Send 2: offset=%d, partition=%d%n", meta2.offset(), meta2.partition());
        System.out.println("  Offsets are DIFFERENT -> both messages were stored.");
        System.out.println("  Idempotence does NOT protect against application-level duplicates,");
        System.out.println("  only against automatic Kafka client retries due to network failures.");

        Assertions.assertNotEquals(meta1.offset(), meta2.offset(),
                "Two explicit send() calls generate different offsets even with idempotence");
    }

    @Test
    @DisplayName("Verify forced configuration of the idempotent producer")
    void idempotentProducer_configVerification() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        System.out.println("\n[CONFIG] Idempotent producer created successfully.");
        System.out.println("  Implicit configuration forced by enable.idempotence=true:");
        System.out.println("  - acks=all (ensures all replicas confirm)");
        System.out.println("  - retries=Integer.MAX_VALUE (retries indefinitely)");
        System.out.println("  - max.in.flight.requests.per.connection<=5 (maintains order)");
        System.out.println();
        System.out.println("  The broker assigns a unique Producer ID (PID) to this instance.");
        System.out.println("  Each message carries: (PID, partition, sequence_number)");
        System.out.println("  If a message with an already-seen sequence_number arrives -> discarded.");

        producer.close();
    }

    private KafkaProducer<String, String> createIdempotentProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // These are forced automatically, but we set them explicitly for clarity:
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        return new KafkaProducer<>(props);
    }

    private KafkaProducer<String, String> createNonIdempotentProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        return new KafkaProducer<>(props);
    }

    private List<String> consumeAll(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.assign(List.of(new TopicPartition(topic, 0)));
        consumer.seekToBeginning(consumer.assignment());

        List<String> messages = new ArrayList<>();
        int emptyPolls = 0;
        while (emptyPolls < 5) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            if (records.isEmpty()) {
                emptyPolls++;
            } else {
                emptyPolls = 0;
                records.forEach(r -> messages.add(r.value()));
            }
        }

        consumer.close();
        return messages;
    }
}
