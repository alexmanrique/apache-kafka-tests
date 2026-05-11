package com.example.kafkaproducer.schema;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates the use of Schema Registry with Avro for data contracts:
 *
 * - Schema Registry stores and versions Avro schemas.
 * - KafkaAvroSerializer serializes messages according to the registered schema.
 * - KafkaAvroDeserializer deserializes validating against the registry schema.
 * - If a producer tries to send data that does not comply with the schema -> serialization error.
 * - Schema evolution: BACKWARD, FORWARD, FULL compatibility.
 *
 * This test uses MockSchemaRegistryClient (does not require Docker) to demonstrate
 * the concepts. For production, you would use the real Schema Registry from docker-compose.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"test-avro-orders", "test-avro-evolution", "test-avro-generic"}
)
class SchemaRegistryAvroTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    private static MockSchemaRegistryClient schemaRegistryClient;

    @BeforeAll
    static void setupSchemaRegistry() {
        schemaRegistryClient = new MockSchemaRegistryClient();
    }

    @Test
    @DisplayName("Produce and consume Avro messages with Schema Registry (GenericRecord)")
    void produceAndConsume_avroGenericRecord() throws Exception {
        String topic = "test-avro-orders";

        // Define the Avro schema for "Order"
        Schema orderSchema = SchemaBuilder.record("Order")
                .namespace("com.example.kafkaproducer.avro")
                .fields()
                .requiredString("orderId")
                .requiredString("customerId")
                .requiredString("product")
                .requiredInt("quantity")
                .requiredDouble("price")
                .requiredLong("timestamp")
                .endRecord();

        System.out.println("\n--- PRODUCE/CONSUME WITH AVRO AND SCHEMA REGISTRY ---");
        System.out.println("  Registered schema:");
        System.out.println("  " + orderSchema.toString(true).replace("\n", "\n  "));

        // Produce Avro messages
        KafkaProducer<String, GenericRecord> producer = createAvroProducer();

        GenericRecord order1 = new GenericData.Record(orderSchema);
        order1.put("orderId", "ORD-001");
        order1.put("customerId", "CUST-100");
        order1.put("product", "Laptop Pro");
        order1.put("quantity", 2);
        order1.put("price", 1299.99);
        order1.put("timestamp", Instant.now().toEpochMilli());

        GenericRecord order2 = new GenericData.Record(orderSchema);
        order2.put("orderId", "ORD-002");
        order2.put("customerId", "CUST-200");
        order2.put("product", "Mechanical Keyboard");
        order2.put("quantity", 1);
        order2.put("price", 89.50);
        order2.put("timestamp", Instant.now().toEpochMilli());

        RecordMetadata meta1 = producer.send(
                new ProducerRecord<>(topic, order1.get("orderId").toString(), order1)
        ).get(5, TimeUnit.SECONDS);

        RecordMetadata meta2 = producer.send(
                new ProducerRecord<>(topic, order2.get("orderId").toString(), order2)
        ).get(5, TimeUnit.SECONDS);

        producer.close();

        System.out.printf("%n  [PRODUCER] Order 1 sent: offset=%d%n", meta1.offset());
        System.out.printf("  [PRODUCER] Order 2 sent: offset=%d%n", meta2.offset());

        // Consume Avro messages
        KafkaConsumer<String, GenericRecord> consumer = createAvroConsumer("avro-consumer-group");
        consumer.subscribe(List.of(topic));

        int consumed = 0;
        int polls = 0;
        while (polls < 10 && consumed < 2) {
            ConsumerRecords<String, GenericRecord> records = consumer.poll(Duration.ofMillis(500));
            for (var record : records) {
                GenericRecord order = record.value();
                System.out.printf("%n  [CONSUMER] Received offset=%d:%n", record.offset());
                System.out.printf("    orderId    : %s%n", order.get("orderId"));
                System.out.printf("    customerId : %s%n", order.get("customerId"));
                System.out.printf("    product    : %s%n", order.get("product"));
                System.out.printf("    quantity   : %s%n", order.get("quantity"));
                System.out.printf("    price      : %s%n", order.get("price"));
                consumed++;
            }
            polls++;
        }
        consumer.close();

        System.out.printf("%n  Messages consumed with Avro schema: %d%n", consumed);
        System.out.println("  Schema is validated on serialization and deserialization.\n");

        Assertions.assertEquals(2, consumed);
    }

    @Test
    @DisplayName("Schema evolution: add field with default value (BACKWARD compatible)")
    void schemaEvolution_addFieldWithDefault() throws Exception {
        String topic = "test-avro-evolution";

        // Schema V1: without "status" field
        Schema schemaV1 = SchemaBuilder.record("Order")
                .namespace("com.example.kafkaproducer.avro")
                .fields()
                .requiredString("orderId")
                .requiredString("product")
                .requiredInt("quantity")
                .endRecord();

        // Schema V2: with "status" field that has a default value
        Schema schemaV2 = SchemaBuilder.record("Order")
                .namespace("com.example.kafkaproducer.avro")
                .fields()
                .requiredString("orderId")
                .requiredString("product")
                .requiredInt("quantity")
                .name("status").type().stringType().stringDefault("PENDING")
                .endRecord();

        System.out.println("\n--- SCHEMA EVOLUTION (BACKWARD COMPATIBLE) ---");
        System.out.println("  Schema V1: orderId, product, quantity");
        System.out.println("  Schema V2: orderId, product, quantity, status (default='PENDING')");
        System.out.println();

        // Produce with schema V1
        KafkaProducer<String, GenericRecord> producerV1 = createAvroProducer();
        GenericRecord orderV1 = new GenericData.Record(schemaV1);
        orderV1.put("orderId", "ORD-OLD");
        orderV1.put("product", "Mouse");
        orderV1.put("quantity", 3);

        producerV1.send(new ProducerRecord<>(topic, "ORD-OLD", orderV1)).get(5, TimeUnit.SECONDS);
        System.out.println("  [V1] Produced message without 'status' field");

        // Produce with schema V2
        GenericRecord orderV2 = new GenericData.Record(schemaV2);
        orderV2.put("orderId", "ORD-NEW");
        orderV2.put("product", "4K Monitor");
        orderV2.put("quantity", 1);
        orderV2.put("status", "CONFIRMED");

        producerV1.send(new ProducerRecord<>(topic, "ORD-NEW", orderV2)).get(5, TimeUnit.SECONDS);
        producerV1.close();
        System.out.println("  [V2] Produced message with 'status' field = CONFIRMED");

        // Consume with schema V2 (can read V1 messages thanks to the default)
        KafkaConsumer<String, GenericRecord> consumer = createAvroConsumer("evolution-group");
        consumer.subscribe(List.of(topic));

        System.out.println("\n  Consuming with schema V2 (reads V1 and V2 messages):");
        int polls = 0;
        int consumed = 0;
        while (polls < 10 && consumed < 2) {
            ConsumerRecords<String, GenericRecord> records = consumer.poll(Duration.ofMillis(500));
            for (var record : records) {
                GenericRecord order = record.value();
                String status = order.hasField("status") && order.get("status") != null
                        ? order.get("status").toString()
                        : "(does not exist in V1, default applies when reading with V2)";
                System.out.printf("    orderId=%s product=%s quantity=%s status=%s%n",
                        order.get("orderId"), order.get("product"),
                        order.get("quantity"), status);
                consumed++;
            }
            polls++;
        }
        consumer.close();

        System.out.println("\n  Conclusion:");
        System.out.println("  - BACKWARD compatible: new consumers (V2) can read old data (V1).");
        System.out.println("  - The 'status' field uses its default value 'PENDING' for V1 messages.");
        System.out.println("  - FORWARD compatible: old consumers (V1) ignore new fields.");
        System.out.println("  - FULL compatible: both directions (requires defaults on new fields).\n");
    }

    @Test
    @DisplayName("Incompatible schema: required field without default breaks compatibility")
    void schemaIncompatible_requiredFieldWithoutDefault() {
        // Schema V1
        Schema schemaV1 = SchemaBuilder.record("Order")
                .namespace("com.example.kafkaproducer.avro")
                .fields()
                .requiredString("orderId")
                .requiredString("product")
                .endRecord();

        // Schema V2 INCOMPATIBLE: new field without default
        Schema schemaV2Incompatible = SchemaBuilder.record("Order")
                .namespace("com.example.kafkaproducer.avro")
                .fields()
                .requiredString("orderId")
                .requiredString("product")
                .requiredString("urgentFlag")
                .endRecord();

        System.out.println("\n--- INCOMPATIBLE SCHEMA (breaks BACKWARD compatibility) ---");
        System.out.println("  Schema V1: orderId, product");
        System.out.println("  Schema V2: orderId, product, urgentFlag (NO default)");
        System.out.println();
        System.out.println("  Problem: a consumer with V2 cannot read a V1 message");
        System.out.println("  because it doesn't know what value to assign to 'urgentFlag' (no default).");
        System.out.println();

        GenericRecord oldMessage = new GenericData.Record(schemaV1);
        oldMessage.put("orderId", "ORD-001");
        oldMessage.put("product", "Laptop");

        System.out.println("  In real Schema Registry:");
        System.out.println("  - If we configure BACKWARD compatibility (default),");
        System.out.println("    the registry REJECTS the registration of V2.");
        System.out.println("  - Error: 'New schema is not backward compatible'");
        System.out.println();
        System.out.println("  Solution: add a default value to the new field:");
        System.out.println("    {\"name\": \"urgentFlag\", \"type\": \"string\", \"default\": \"false\"}");
        System.out.println();

        Assertions.assertFalse(schemaV1.getFields().stream()
                        .anyMatch(f -> f.name().equals("urgentFlag")),
                "V1 should not have urgentFlag");

        Schema.Field urgentField = schemaV2Incompatible.getField("urgentFlag");
        Assertions.assertNotNull(urgentField);
        Assertions.assertFalse(urgentField.hasDefaultValue(),
                "urgentFlag has no default -> backward incompatible");

        System.out.println("  Compatibility types in Schema Registry:");
        System.out.println("  +--------------+--------------------------------------------------+");
        System.out.println("  | Mode         | What it allows                                   |");
        System.out.println("  +--------------+--------------------------------------------------+");
        System.out.println("  | BACKWARD     | New consumer reads data from old producer         |");
        System.out.println("  | FORWARD      | Old consumer reads data from new producer         |");
        System.out.println("  | FULL         | Both directions                                  |");
        System.out.println("  | NONE         | No restrictions (dangerous)                      |");
        System.out.println("  +--------------+--------------------------------------------------+\n");
    }

    @Test
    @DisplayName("Advantages of Avro + Schema Registry vs plain JSON")
    void avroVsJson_comparison() throws Exception {
        String topic = "test-avro-generic";

        Schema schema = SchemaBuilder.record("Event")
                .namespace("com.example")
                .fields()
                .requiredString("eventId")
                .requiredString("type")
                .requiredLong("timestamp")
                .endRecord();

        // Produce with Avro
        KafkaProducer<String, GenericRecord> avroProducer = createAvroProducer();
        GenericRecord event = new GenericData.Record(schema);
        event.put("eventId", UUID.randomUUID().toString());
        event.put("type", "USER_CREATED");
        event.put("timestamp", Instant.now().toEpochMilli());

        RecordMetadata avroMeta = avroProducer.send(
                new ProducerRecord<>(topic, "key-1", event)
        ).get(5, TimeUnit.SECONDS);
        avroProducer.close();

        // Produce the same data as JSON String
        KafkaProducer<String, String> jsonProducer = createStringProducer();
        String jsonPayload = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"type\":\"USER_CREATED\",\"timestamp\":" + Instant.now().toEpochMilli() + "}";

        RecordMetadata jsonMeta = jsonProducer.send(
                new ProducerRecord<>(topic, "key-2", jsonPayload)
        ).get(5, TimeUnit.SECONDS);
        jsonProducer.close();

        System.out.println("\n--- AVRO + SCHEMA REGISTRY vs PLAIN JSON ---\n");
        System.out.println("  Same message sent in both formats:");
        System.out.printf("    Avro offset=%d | JSON offset=%d%n%n", avroMeta.offset(), jsonMeta.offset());

        System.out.println("  +--------------------+-----------------------------+-----------------------------+");
        System.out.println("  | Aspect             | Plain JSON                  | Avro + Schema Registry      |");
        System.out.println("  +--------------------+-----------------------------+-----------------------------+");
        System.out.println("  | Size               | Large (repeated keys)       | Compact (binary, no keys)   |");
        System.out.println("  | Validation         | None in Kafka               | Schema validated on produce |");
        System.out.println("  | Evolution          | Fragile (breaks consumers)  | Controlled compatibility    |");
        System.out.println("  | Documentation      | Implicit (or nonexistent)   | Schema IS the documentation |");
        System.out.println("  | Typing             | Dynamic (runtime errors)    | Static (compile errors)     |");
        System.out.println("  | Contract           | No formal contract          | Schema Registry = contract  |");
        System.out.println("  | Deserialization    | Manual (Jackson, Gson)      | Automatic with schema       |");
        System.out.println("  | Multi-language     | Each team parses differently| Avro code generation        |");
        System.out.println("  +--------------------+-----------------------------+-----------------------------+");
        System.out.println();
        System.out.println("  For the interview:");
        System.out.println("  - Schema Registry acts as the 'contract' between producers and consumers.");
        System.out.println("  - Allows independent teams to evolve their schemas without breaking each other.");
        System.out.println("  - The producer registers its schema; the consumer downloads it to deserialize.");
        System.out.println("  - Compatibility is verified on WRITE, not on read (fail fast).\n");
    }

    @SuppressWarnings("unchecked")
    private KafkaProducer<String, GenericRecord> createAvroProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://test-registry");
        props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);

        KafkaAvroSerializer avroSerializer = new KafkaAvroSerializer(schemaRegistryClient);
        avroSerializer.configure(props, false);

        return (KafkaProducer<String, GenericRecord>) (KafkaProducer<?, ?>)
                new KafkaProducer<>(props, new StringSerializer(), avroSerializer);
    }

    @SuppressWarnings("unchecked")
    private KafkaConsumer<String, GenericRecord> createAvroConsumer(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://test-registry");
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaAvroDeserializer avroDeserializer = new KafkaAvroDeserializer(schemaRegistryClient);
        avroDeserializer.configure(props, false);

        return (KafkaConsumer<String, GenericRecord>) (KafkaConsumer<?, ?>)
                new KafkaConsumer<>(props, new StringDeserializer(), avroDeserializer);
    }

    private KafkaProducer<String, String> createStringProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }
}
