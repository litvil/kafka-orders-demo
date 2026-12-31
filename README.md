# Kafka Orders Demo (Spring Boot 4.1 + Apache Kafka 4.2 KRaft)

Companion demo repository for **[Apache Kafka 4.2 (KRaft) with Spring Boot: Part 1 — Practical Basics](https://illia.litv.ca/blog/apache-kafka-basics-with-spring-boot-part-1/)**.

An HTTP request to `POST /api/orders` validates the payload, assigns an `orderId` if omitted, publishes an `OrderPlacedEvent` keyed by `customerId` to the 3-partition `orders` topic, and immediately returns `202 Accepted`. A `@KafkaListener` consumer in the `order-processors` group logs each received event alongside its partition and offset.

## Prerequisites

- **Java 21+** (Maven Wrapper `./mvnw` is included — no global Maven install required)
- **Docker** with Compose v2 (`docker compose`) — only needed for running the local broker; `./mvnw test` uses an embedded KRaft Kafka broker

## Project Layout

```text
demo/
├── docker-compose.yml                                       # Single-node apache/kafka:4.2.0 (KRaft)
├── pom.xml                                                  # Spring Boot 4.1.4 + Java 21
└── src/
    ├── main/
    │   ├── java/ca/litv/kafkademo/
    │   │   ├── KafkaDemoApplication.java
    │   │   ├── config/KafkaTopicConfig.java                 # Creates "orders" topic (3 partitions, 1 replica)
    │   │   ├── consumer/OrderEventConsumer.java             # @KafkaListener for group "order-processors"
    │   │   ├── model/OrderPlacedEvent.java                  # Java record payload
    │   │   ├── producer/OrderEventProducer.java             # KafkaTemplate keyed by customerId
    │   │   └── web/OrderController.java                     # POST /api/orders -> 202 Accepted / 400 Bad Request
    │   └── resources/application.yml                        # JacksonJsonSerializer / JacksonJsonDeserializer
    └── test/java/ca/litv/kafkademo/
        └── OrderFlowIntegrationTest.java                    # @EmbeddedKafka end-to-end tests
```

## 1. Run the Automated Tests (No Docker Required)

```bash
./mvnw test
```

`OrderFlowIntegrationTest` spins up an embedded 3-partition KRaft Kafka broker (`@EmbeddedKafka`) and verifies:

1. `publishesAndConsumesOrderEventEndToEnd` — `POST /api/orders` returns `202 Accepted` and the consumer deserializes the `OrderPlacedEvent` JSON payload using `JacksonJsonSerializer` / `JacksonJsonDeserializer`.
2. `routesSameCustomerOrdersToSamePartitionInOrder` — two orders for `cust-42` land on the same partition with strictly increasing offsets.
3. `rejectsInvalidOrderPayloadWithoutPublishing` — blank `customerId`, blank `item`, negative `amount`, or zero `amount` return `400 Bad Request` and publish nothing to `orders`.

## 2. Start Apache Kafka 4.2 (KRaft Mode)

```bash
docker compose up -d
```

This starts a single combined `broker,controller` node (`kafka-broker`) running `apache/kafka:4.2.0` on `localhost:9092`.

Stop it when finished:

```bash
docker compose down
```

## 3. Run the Spring Boot Application

```bash
./mvnw spring-boot:run
```

On startup, Spring's `KafkaAdmin` creates the `orders` topic with 3 partitions and replication factor 1 (via `KafkaTopicConfig.ordersTopic()`).

## 4. Send Sample Orders

Send 4 orders across two customers (`cust-42` and `cust-99`):

```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"ord-101","customerId":"cust-42","item":"Espresso Machine","amount":249.00}'

curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"ord-102","customerId":"cust-99","item":"Pour-Over Kettle","amount":89.50}'

curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"ord-103","customerId":"cust-42","item":"Burr Grinder","amount":129.00}'

curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-99","item":"Paper Filters","amount":14.00}'
```

Notice in the application logs that both `cust-42` orders (`ord-101`, `ord-103`) land on the same partition with sequential offsets, and both `cust-99` orders (`ord-102`, plus the auto-generated UUID `orderId`) share a partition.

## 5. Inspect Topic & Consumer Group Lag with Kafka CLI

Describe the `orders` topic (confirming 3 partitions and leader assignment):

```bash
docker exec -it kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic orders \
  --bootstrap-server localhost:9092
```

Check `CURRENT-OFFSET`, `LOG-END-OFFSET`, and `LAG` for the `order-processors` consumer group:

```bash
docker exec -it kafka-broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --describe \
  --group order-processors \
  --bootstrap-server localhost:9092
```

## License

MIT — see [LICENSE](LICENSE).
