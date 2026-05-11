# Kafka Tests

Hands-on project to practice Apache Kafka concepts with Spring Boot. Includes integration tests covering producer and consumer configurations commonly discussed in senior-level interviews.

## Topics Covered

| Test Class | Concept |
|---|---|
| `AcksComparisonTest` | Producer acknowledgments: `acks=0`, `acks=1`, `acks=all` |
| `BatchingComparisonTest` | Batching optimization: `linger.ms` and `batch.size` impact on throughput |
| `IdempotenceTest` | Idempotent producer: `enable.idempotence=true`, PID + sequence numbers |
| `FailureAndRetryTest` | Failure handling: `delivery.timeout.ms`, retries, backoff |
| `OffsetManagementTest` | Consumer offset strategies: auto-commit, sync, async, combined pattern |
| `RebalanceListenerTest` | Consumer rebalancing: `ConsumerRebalanceListener`, partition revocation |
| `ConsumerLagZombieTest` | Zombie consumers: `max.poll.interval.ms` vs `session.timeout.ms` |
| `SchemaRegistryAvroTest` | Schema Registry + Avro: contracts, evolution, compatibility modes |

## Prerequisites

- Java 17+
- Maven 3.8+
- Docker & Docker Compose (for running Kafka locally)

## Running the Tests

Tests use an embedded Kafka broker (no Docker required):

```bash
cd producer
mvn test
```

Run a specific test class:

```bash
mvn test -Dtest=AcksComparisonTest
mvn test -Dtest=BatchingComparisonTest
mvn test -Dtest=IdempotenceTest
mvn test -Dtest=FailureAndRetryTest
mvn test -Dtest=OffsetManagementTest
mvn test -Dtest=RebalanceListenerTest
mvn test -Dtest=ConsumerLagZombieTest
mvn test -Dtest=SchemaRegistryAvroTest
```

## Running Kafka Locally (Docker)

Start Kafka (KRaft mode, no Zookeeper) and Schema Registry:

```bash
docker compose up -d
```

This starts:
- **Kafka** on `localhost:9092`
- **Schema Registry** on `localhost:8081`

## Using the Producer API

With Docker running, start the Spring Boot application:

```bash
cd producer
mvn spring-boot:run
```

Send a message:

```bash
curl -X POST http://localhost:8080/api/messages -H 'Content-Type: text/plain' -d 'Hello Kafka'
```

Send with key and custom topic:

```bash
curl -X POST 'http://localhost:8080/api/messages?topic=my-topic&key=user-1' \
  -H 'Content-Type: text/plain' -d 'Message with key'
```

Consume from the Docker container:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic messages --from-beginning --bootstrap-server localhost:9092
```

## Project Structure

```
kafka-tests/
├── docker-compose.yml              # Kafka + Schema Registry
├── pom.xml                         # Parent POM (multi-module)
└── producer/
    ├── pom.xml
    └── src/
        ├── main/
        │   ├── avro/               # Avro schema definitions
        │   ├── java/               # Spring Boot app (controller, service, config)
        │   └── resources/          # application.yml
        └── test/java/              # Integration tests
            └── com/example/kafkaproducer/
                ├── AcksComparisonTest.java
                ├── BatchingComparisonTest.java
                ├── IdempotenceTest.java
                ├── FailureAndRetryTest.java
                ├── consumer/
                │   ├── OffsetManagementTest.java
                │   ├── RebalanceListenerTest.java
                │   └── ConsumerLagZombieTest.java
                └── schema/
                    └── SchemaRegistryAvroTest.java
```

## License

MIT
