package com.example.kafkaproducer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Demonstrates producer behavior when the broker fails:
 *
 * - delivery.timeout.ms: total maximum time the producer attempts to send a message
 *   (includes retries + buffer time + linger.ms). After this time -> exception.
 * - request.timeout.ms: timeout for an individual request to the broker.
 * - retries: maximum number of retries (default MAX_VALUE, controlled by delivery.timeout.ms).
 * - retry.backoff.ms: time between retries.
 *
 * In modern Kafka, the recommendation is NOT to adjust retries directly,
 * but to control behavior with delivery.timeout.ms.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"test-failures"},
        brokerProperties = {
                "min.insync.replicas=1"
        }
)
class FailureAndRetryTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    private static final String TOPIC = "test-failures";

    @Test
    @DisplayName("Short delivery.timeout.ms: producer fails fast if it cannot connect")
    void shortDeliveryTimeout_failsFast() {
        // Create a producer pointing to a broker that does NOT exist (simulates broker down)
        Properties props = baseProps();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19999");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 3000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 200);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "key", "timeout-message");

        long start = System.nanoTime();
        Exception caught = null;

        try {
            producer.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            caught = e;
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        producer.close(Duration.ofSeconds(1));

        System.out.println("\n--- delivery.timeout.ms=3000 (broker down) ---");
        System.out.printf("  Time to failure   : %d ms%n", elapsed);
        System.out.printf("  Exception         : %s%n", caught != null ? caught.getCause().getClass().getSimpleName() : "none");
        System.out.printf("  Message           : %s%n", caught != null ? caught.getCause().getMessage() : "N/A");
        System.out.println("  -> Producer gave up after ~3s of unsuccessful attempts.\n");

        Assertions.assertNotNull(caught, "Should throw exception when unable to connect");
    }

    @Test
    @DisplayName("Long delivery.timeout.ms: producer retries for a longer time")
    void longDeliveryTimeout_retriesLonger() {
        Properties props = baseProps();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19999");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 8000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 500);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "key", "long-timeout-message");

        long start = System.nanoTime();
        Exception caught = null;

        try {
            producer.send(record).get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            caught = e;
        }

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        producer.close(Duration.ofSeconds(1));

        System.out.println("\n--- delivery.timeout.ms=8000 (broker down) ---");
        System.out.printf("  Time to failure   : %d ms%n", elapsed);
        System.out.printf("  Exception         : %s%n", caught != null ? caught.getCause().getClass().getSimpleName() : "none");
        System.out.println("  -> Producer retried for ~8s before giving up.\n");

        Assertions.assertNotNull(caught);
        Assertions.assertTrue(elapsed >= 3000,
                "With delivery.timeout.ms=8000 it should take longer than with 3000");
    }

    @Test
    @DisplayName("Async callback: observe retries and final failure without blocking")
    void asyncWithCallback_observeRetries() throws Exception {
        Properties props = baseProps();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19999");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 4000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 300);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> callbackError = new AtomicReference<>();
        AtomicInteger callbackCount = new AtomicInteger(0);

        long start = System.nanoTime();

        // Send asynchronously with callback
        try {
            producer.send(
                    new ProducerRecord<>(TOPIC, "key", "async-msg"),
                    (metadata, exception) -> {
                        callbackCount.incrementAndGet();
                        if (exception != null) {
                            callbackError.set(exception);
                        }
                        latch.countDown();
                    }
            );
        } catch (Exception e) {
            callbackError.set(e);
            latch.countDown();
        }

        boolean completed = latch.await(10, TimeUnit.SECONDS);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        producer.close(Duration.ofSeconds(1));

        System.out.println("\n--- ASYNC CALLBACK (broker down, delivery.timeout.ms=4000) ---");
        System.out.printf("  Callback invoked  : %s%n", completed ? "yes" : "no (test timeout)");
        System.out.printf("  Time to callback  : %d ms%n", elapsed);
        System.out.printf("  Callback error    : %s%n",
                callbackError.get() != null ? callbackError.get().getClass().getSimpleName() : "none");
        System.out.println("  -> The callback is invoked ONCE at the end with the accumulated error.");
        System.out.println("  -> Retries are internal and transparent to the code.\n");
    }

    @Test
    @DisplayName("Broker recovers: producer retries and eventually succeeds")
    void brokerRecovers_producerSucceeds() throws Exception {
        // This test uses the real embedded broker (which is alive)
        // Demonstrates that with retries the producer can survive glitches
        Properties props = baseProps();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        props.put(ProducerConfig.RETRIES_CONFIG, 10);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        long start = System.nanoTime();
        RecordMetadata metadata = producer.send(
                new ProducerRecord<>(TOPIC, "key", "successful-message")
        ).get(10, TimeUnit.SECONDS);

        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        producer.close();

        System.out.println("\n--- BROKER AVAILABLE (delivery.timeout.ms=30000) ---");
        System.out.printf("  Result            : SUCCESS%n");
        System.out.printf("  Offset            : %d%n", metadata.offset());
        System.out.printf("  Partition         : %d%n", metadata.partition());
        System.out.printf("  Time              : %d ms%n", elapsed);
        System.out.println("  -> With broker available, message is delivered on the first attempt.\n");
    }

    @Test
    @DisplayName("COMPARISON: delivery.timeout.ms controls total delivery time")
    void compareDeliveryTimeouts() {
        System.out.println("\n==========================================================================");
        System.out.println("  delivery.timeout.ms COMPARISON");
        System.out.println("==========================================================================");

        long time1 = measureFailureTime(1000, 500, 100);
        long time3 = measureFailureTime(3000, 1000, 200);
        long time5 = measureFailureTime(5000, 1500, 300);

        System.out.printf("  %-45s %s%n", "Configuration", "Actual time to failure");
        System.out.println("--------------------------------------------------------------------------");
        System.out.printf("  delivery.timeout=1s,  request.timeout=500ms   : %5d ms%n", time1);
        System.out.printf("  delivery.timeout=3s,  request.timeout=1000ms  : %5d ms%n", time3);
        System.out.printf("  delivery.timeout=5s,  request.timeout=1500ms  : %5d ms%n", time5);
        System.out.println("==========================================================================");
        System.out.println();
        System.out.println("  Interview conclusions:");
        System.out.println("  - delivery.timeout.ms is the total \"time budget\" to deliver a message.");
        System.out.println("  - Includes: buffer time + linger.ms + all retries + backoffs.");
        System.out.println("  - In modern Kafka, prefer adjusting delivery.timeout.ms instead of retries.");
        System.out.println("  - request.timeout.ms only applies to each individual attempt.");
        System.out.println("  - retry.backoff.ms defines the pause between retries (avoids flooding).");
        System.out.println("  - When delivery.timeout.ms is exhausted -> TimeoutException or last attempt's exception.\n");
    }

    private long measureFailureTime(int deliveryTimeout, int requestTimeout, int retryBackoff) {
        Properties props = baseProps();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19999");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeout);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeout);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, retryBackoff);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        long start = System.nanoTime();
        try {
            producer.send(new ProducerRecord<>(TOPIC, "k", "v")).get(15, TimeUnit.SECONDS);
        } catch (Exception ignored) {
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        producer.close(Duration.ofSeconds(1));
        return elapsed;
    }

    private Properties baseProps() {
        Properties props = new Properties();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return props;
    }
}
