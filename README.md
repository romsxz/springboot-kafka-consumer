# Spring Boot Kafka Consumer

> **Industry-Standard Event Consumption Service** — Apache Kafka + Spring Boot 3.4 + Java 17

A production-ready demonstration of Apache Kafka event consumption implementing the **Idempotent Consumer Pattern**, **Manual Acknowledgment**, **Dead Letter Topic (DLT)**, and **Exponential Backoff Retry** — the cornerstones of reliable event-driven microservices.

---

> ### Companion Project Required
>
> This service is the **consumer** half of a two-project system. It pairs with:
>
> []()**[springboot-kafka-producer](../springboot-kafka-producer)** — runs on **port 8080** and publishes Order events to Kafka.
>[]()
> | Service | Port | Role |
> |---------|------|------|
> | `springboot-kafka-producer` | **8080** | Publishes events → Kafka |
> | `springboot-kafka-consumer` | **8081** | Consumes events ← Kafka ← *this project* |
> | Apache Kafka Broker | **9092** | The message bus connecting both |
>
> You must run **all three** (Kafka + producer + consumer) together to see the full event-driven flow. See [§15 — Related Projects & Full Stack Setup](#related-projects) for the complete guide.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Technology Stack](#2-technology-stack)
3. [Why Kafka Consumer? When to Use It?](#3-why-kafka-consumer-when-to-use-it)
4. [Architecture & Design](#4-architecture--design)
5. [Project Structure](#5-project-structure)
6. [API Workflow](#6-api-workflow)
7. [Kafka Topics & Consumer Groups](#7-kafka-topics--consumer-groups)
8. [Key Patterns Implemented](#8-key-patterns-implemented)
9. [Quick Start](#9-quick-start)
10. [Swagger UI Testing Guide](#10-swagger-ui-testing-guide)
11. [Running Tests](#11-running-tests)
12. [Advantages & Industry Best Practices Applied](#12-advantages--industry-best-practices-applied)
13. [Scaling to Production](#13-scaling-to-production)
14. [Key Configuration Reference](#14-key-configuration-reference)
15. [Related Projects & Full Stack Setup](#related-projects)

---

## 1. Project Overview

### What is this project?

This service is the **consumer side** of an event-driven Order management system. It **listens** to Apache Kafka topics where the [springboot-kafka-producer](../springboot-kafka-producer) publishes Order lifecycle events (created, updated, cancelled), **processes** those events with idempotency guarantees, and **persists** the results to a database with full audit trail.

### What does it do?

```
Kafka Broker
     │
     ├── order-events (ALL events) ──────────► OrderEventConsumer
     ├── order.created ───────────────────────► OrderEventConsumer
     ├── order.updated ───────────────────────► OrderEventConsumer
     └── order.cancelled ─────────────────────► OrderEventConsumer
                                                        │
                                                        ▼
                                              EventProcessingService
                                                        │
                                          ┌─────────────┴────────────┐
                                    Duplicate?                     New Event?
                                          │                            │
                                   SKIPPED_DUPLICATE              PROCESSED
                                          │                            │
                                          └──────────┬────────────────┘
                                                     ▼
                                             H2 Database
                                          (ConsumedEvent table)
                                                     │
                                                     ▼
                                          REST API (port 8081)
                                     ← Query consumed events →
```

### Purpose

| Concern | How This Service Addresses It |
|---------|-------------------------------|
| **Event consumption** | `@KafkaListener` on multiple topics with typed deserialization |
| **Exactly-once processing** | Idempotency check on `eventId` before every processing |
| **No message loss** | Manual acknowledgment — offset committed only after success |
| **Fault tolerance** | Exponential backoff retry + Dead Letter Topic for failures |
| **Auditability** | Every message persisted with Kafka metadata and processing outcome |
| **Observability** | Summary API shows real-time throughput, success rate, error count |

---

## 2. Technology Stack

| Technology | Version | Purpose |
|-----------|---------|---------|
| **Spring Boot** | 3.4.1 | Application framework |
| **Apache Kafka** | (via Spring Kafka) | Message broker for event streaming |
| **Spring Kafka** | (Spring Boot managed) | `@KafkaListener`, consumer factory, error handler |
| **Java** | 17 | Programming language (LTS) |
| **Maven** | 3.x | Dependency management & build |
| **Spring Data JPA** | (Spring Boot managed) | ORM for persisting consumed events |
| **Hibernate** | (Spring Boot managed) | JPA implementation |
| **H2 Database** | (Spring Boot managed) | In-memory database (no setup required) |
| **Lombok** | (Spring Boot managed) | Reduces boilerplate (`@Data`, `@Builder`, `@Slf4j`) |
| **SpringDoc OpenAPI** | 2.7.0 | Swagger UI for API documentation and testing |
| **Spring Actuator** | (Spring Boot managed) | Health checks and metrics |
| **JUnit 5** | (Spring Boot managed) | Unit and integration testing framework |
| **Mockito** | (Spring Boot managed) | Mocking framework for unit tests |
| **Awaitility** | (Spring Boot managed) | Async assertion library for integration tests |

---

## 3. Why Kafka Consumer? When to Use It?

### What is a Kafka Consumer?

A **Kafka Consumer** is an application that **reads messages from Kafka topics** and processes them. Unlike traditional REST API calls (synchronous, request-response), a Kafka Consumer works **asynchronously** — it processes events as they arrive, independently of when they were published.

### When Should You Use a Kafka Consumer?

Use a Kafka Consumer (event-driven consumption) when you need:

| Scenario | Example | Why Kafka? |
|----------|---------|-----------|
| **Decoupled async processing** | Send confirmation email after order | Producer doesn't need to know about email service |
| **Multiple independent consumers** | Inventory + Billing + Shipping all react to ORDER_CREATED | Each service gets its own copy via consumer groups |
| **Event replay** | Reprocess orders after a bug fix | Kafka retains messages for days/weeks |
| **Microservice communication** | Services talk via events, not HTTP | No synchronous dependency; services can be down temporarily |
| **High-throughput pipelines** | Process 100,000 events/second | Kafka partitions allow parallel processing |
| **Audit & compliance** | Log every state change | Kafka's immutable log is a natural audit trail |
| **Event sourcing** | Reconstruct state from events | Replay the event log to rebuild current state |

### When NOT to Use It?

- When you need an **immediate, synchronous response** → Use REST/gRPC instead
- When the **order of operations must be strictly transactional** → Use database transactions
- For **simple CRUD with no downstream effects** → REST + DB is simpler

### Why is This Important to Applications?

> *"In a microservices architecture, services should be as loosely coupled as possible."*

A Kafka Consumer enables:

1. **Resilience**: If the consumer is down, events accumulate in Kafka and are processed when it restarts — zero data loss.
2. **Scalability**: Add consumer instances and Kafka automatically distributes partitions — linear scale-out.
3. **Independence**: Producer and consumer can be deployed independently; no shared code, no version lock-in.
4. **Replayability**: Wrong business logic? Fix it and replay all historical events.
5. **Observability**: Consumer group lag monitoring shows exactly how far behind the consumer is.

---

## 4. Architecture & Design

### Message Flow

```
┌─────────────────────────┐         ┌──────────────────────────────────────────────────────┐
│  springboot-kafka-       │         │              springboot-kafka-consumer                │
│  producer (port 8080)   │         │                   (port 8081)                         │
│                         │         │                                                        │
│  POST /api/v1/orders    │         │  KafkaConsumerConfig                                 │
│          │              │  Kafka  │    └── ConcurrentKafkaListenerContainerFactory        │
│          ▼              │ ──────► │         ├── concurrency=3 (threads)                   │
│  KafkaEventProducer     │         │         ├── AckMode=MANUAL_IMMEDIATE                  │
│    ├── order-events     │         │         └── DefaultErrorHandler (ExponentialBackOff)  │
│    ├── order.created    │         │                                                        │
│    ├── order.updated    │         │  OrderEventConsumer (@KafkaListener)                  │
│    └── order.cancelled  │         │    ├── consumeAllOrderEvents (order-events)            │
│                         │         │    ├── consumeOrderCreatedEvents (order.created)       │
└─────────────────────────┘         │    ├── consumeOrderUpdatedEvents (order.updated)       │
                                    │    └── consumeOrderCancelledEvents (order.cancelled)   │
                                    │                        │                               │
                                    │                        ▼                               │
                                    │  EventProcessingService                                │
                                    │    ├── existsByEventId? → SKIPPED_DUPLICATE             │
                                    │    └── new event?      → PROCESSED                     │
                                    │                        │                               │
                                    │                        ▼                               │
                                    │  ConsumedEventRepository (H2 Database)                 │
                                    │    └── consumed_events table                           │
                                    │                                                        │
                                    │  OrderEventController (REST API)                       │
                                    │    └── Query consumed events                           │
                                    └──────────────────────────────────────────────────────┘
```

### Event Processing State Machine

```
┌──────────────────────────────────────────────────────┐
│                 Incoming Kafka Message                 │
└───────────────────────┬──────────────────────────────┘
                        │
                        ▼
           ┌────────────────────────┐
           │  existsByEventId()?    │
           └────────────┬───────────┘
                        │
            ┌───────────┴───────────┐
            │ YES (duplicate)        │ NO (new event)
            ▼                        ▼
   ┌──────────────────┐    ┌──────────────────────┐
   │ Save as           │    │ Execute business     │
   │ SKIPPED_DUPLICATE │    │ logic                │
   │ ack.acknowledge() │    │ Save as PROCESSED    │
   └──────────────────┘    │ ack.acknowledge()    │
                           └──────────┬───────────┘
                                      │ Exception?
                                      ▼
                           ┌──────────────────────┐
                           │ DO NOT acknowledge   │
                           │ DefaultErrorHandler   │
                           │ Retry with backoff   │
                           │ (1s → 2s → 4s → ...) │
                           └──────────┬───────────┘
                                      │ Max retries exhausted
                                      ▼
                           ┌──────────────────────┐
                           │ DeadLetterPublishing  │
                           │ Recoverer             │
                           │ → order-events.DLT   │
                           └──────────────────────┘
```

### Database Schema

The `consumed_events` table persists every Kafka message received:

```sql
CREATE TABLE consumed_events (
    id                BIGINT       AUTO_INCREMENT PRIMARY KEY,
    event_id          VARCHAR(36)  NOT NULL UNIQUE,   -- Idempotency key
    event_type        VARCHAR(30)  NOT NULL,
    order_number      VARCHAR(50)  NOT NULL,
    customer_id       VARCHAR(50),
    customer_email    VARCHAR(100),
    order_status      VARCHAR(20),
    product_name      VARCHAR(200),
    quantity          INTEGER,
    total_amount      DECIMAL(10,2),
    status_reason     VARCHAR(500),
    correlation_id    VARCHAR(36),
    source            VARCHAR(50),
    version           VARCHAR(10),
    event_timestamp   TIMESTAMP,
    -- Kafka metadata
    topic_name        VARCHAR(100) NOT NULL,
    partition_id      INTEGER      NOT NULL,
    kafka_offset      BIGINT       NOT NULL,
    -- Processing state
    processing_status VARCHAR(20)  NOT NULL,    -- PROCESSED | SKIPPED_DUPLICATE | FAILED
    processing_error  VARCHAR(2000),
    consumed_at       TIMESTAMP    NOT NULL,
    processed_at      TIMESTAMP
);
```

---

## 5. Project Structure

```
springboot-kafka-consumer/
├── pom.xml                                          # Maven dependencies
├── .gitignore
├── README.md
└── src/
    ├── main/
    │   ├── java/com/example/kafkaconsumer/
    │   │   ├── KafkaConsumerApplication.java        # @SpringBootApplication entry point
    │   │   │
    │   │   ├── config/
    │   │   │   ├── KafkaConsumerConfig.java          # ★ Core Kafka configuration
    │   │   │   │   (ConsumerFactory, ContainerFactory,
    │   │   │   │    ErrorHandler, DLT, BackOff, AckMode)
    │   │   │   └── OpenApiConfig.java               # Swagger UI setup
    │   │   │
    │   │   ├── consumer/
    │   │   │   └── OrderEventConsumer.java           # ★ @KafkaListener methods
    │   │   │       (consumes order-events + specific topics)
    │   │   │
    │   │   ├── controller/
    │   │   │   └── OrderEventController.java         # REST API for querying events
    │   │   │
    │   │   ├── dto/
    │   │   │   ├── ApiResponse.java                  # Standard response envelope
    │   │   │   ├── ConsumedEventResponse.java        # Full event + metadata DTO
    │   │   │   └── EventSummaryResponse.java         # Aggregated statistics DTO
    │   │   │
    │   │   ├── entity/
    │   │   │   └── ConsumedEvent.java                # JPA entity (consumed_events table)
    │   │   │
    │   │   ├── enums/
    │   │   │   ├── EventType.java                    # ORDER_CREATED, ORDER_UPDATED, etc.
    │   │   │   ├── OrderStatus.java                  # PENDING, CONFIRMED, SHIPPED, etc.
    │   │   │   └── ProcessingStatus.java             # PROCESSED, SKIPPED_DUPLICATE, FAILED
    │   │   │
    │   │   ├── event/
    │   │   │   └── OrderEvent.java                   # Kafka message payload (mirrored from producer)
    │   │   │
    │   │   ├── exception/
    │   │   │   ├── EventNotFoundException.java
    │   │   │   ├── EventProcessingException.java
    │   │   │   └── GlobalExceptionHandler.java       # @RestControllerAdvice
    │   │   │
    │   │   ├── repository/
    │   │   │   └── ConsumedEventRepository.java      # JPA repository + idempotency check
    │   │   │
    │   │   └── service/
    │   │       └── EventProcessingService.java       # ★ Business logic + idempotency
    │   │
    │   └── resources/
    │       └── application.yml                       # App + Kafka + H2 + Swagger config
    │
    └── test/
        └── java/com/example/kafkaconsumer/
            ├── service/
            │   └── EventProcessingServiceTest.java   # Mockito unit tests
            ├── consumer/
            │   └── OrderEventConsumerTest.java       # Mockito unit tests
            ├── controller/
            │   └── OrderEventControllerTest.java     # @WebMvcTest tests
            └── integration/
                └── KafkaConsumerIntegrationTest.java # @EmbeddedKafka end-to-end tests
```

---

## 6. API Workflow

### Base URL: `http://localhost:8081/api/v1/events`

All responses follow the standard envelope:
```json
{
  "success": true,
  "message": "...",
  "data": { ... },
  "timestamp": "2024-01-15T10:30:00",
  "requestId": "uuid"
}
```

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/v1/events/summary` | Aggregated statistics (total, by type, by status, success rate) |
| `GET` | `/api/v1/events` | All consumed events |
| `GET` | `/api/v1/events/{id}` | Single event by database ID |
| `GET` | `/api/v1/events/event-id/{eventId}` | Single event by Kafka event UUID |
| `GET` | `/api/v1/events/order/{orderNumber}` | All events for a specific order (full lifecycle) |
| `GET` | `/api/v1/events/type/{eventType}` | Filter by type: `ORDER_CREATED`, `ORDER_UPDATED`, etc. |
| `GET` | `/api/v1/events/status/{processingStatus}` | Filter by status: `PROCESSED`, `SKIPPED_DUPLICATE`, `FAILED` |
| `GET` | `/api/v1/events/topic/{topicName}` | Filter by Kafka topic: `order-events`, `order.created`, etc. |

### Sample API Workflow

#### Step 1 — Check consumer health and statistics
```bash
GET http://localhost:8081/api/v1/events/summary
```
```json
{
  "success": true,
  "data": {
    "totalEventsReceived": 24,
    "processedCount": 20,
    "skippedDuplicateCount": 4,
    "failedCount": 0,
    "successRatePercent": 83.33,
    "eventsByType": {
      "ORDER_CREATED": 8,
      "ORDER_UPDATED": 12,
      "ORDER_CANCELLED": 4
    },
    "eventsByTopic": {
      "order-events": 16,
      "order.created": 4,
      "order.updated": 4
    },
    "lastEventConsumedAt": "2024-01-15T10:45:23"
  }
}
```

#### Step 2 — View all consumed events
```bash
GET http://localhost:8081/api/v1/events
```

#### Step 3 — Trace a specific order's full event history
```bash
GET http://localhost:8081/api/v1/events/order/ORD-20240115-001
```
```json
{
  "success": true,
  "data": [
    {
      "eventType": "ORDER_CREATED",
      "orderStatus": "PENDING",
      "processingStatus": "PROCESSED",
      "topicName": "order-events",
      "partitionId": 0,
      "kafkaOffset": 0,
      "consumedAt": "2024-01-15T10:00:00"
    },
    {
      "eventType": "ORDER_UPDATED",
      "orderStatus": "CONFIRMED",
      "processingStatus": "PROCESSED",
      "topicName": "order-events",
      "partitionId": 0,
      "kafkaOffset": 1,
      "consumedAt": "2024-01-15T10:05:00"
    },
    {
      "eventType": "ORDER_UPDATED",
      "orderStatus": "SHIPPED",
      "processingStatus": "PROCESSED",
      "topicName": "order-events",
      "partitionId": 0,
      "kafkaOffset": 2,
      "consumedAt": "2024-01-15T10:30:00"
    }
  ]
}
```

#### Step 4 — Check for failed events
```bash
GET http://localhost:8081/api/v1/events/status/FAILED
```

#### Step 5 — Look up a specific event by its Kafka UUID
```bash
GET http://localhost:8081/api/v1/events/event-id/550e8400-e29b-41d4-a716-446655440000
```

#### Step 6 — Verify idempotency — check duplicate events
```bash
GET http://localhost:8081/api/v1/events/status/SKIPPED_DUPLICATE
```

---

## 7. Kafka Topics & Consumer Groups

### Topic Subscriptions

| Kafka Topic | Consumer Group | Event Types | Purpose |
|-------------|---------------|-------------|---------|
| `order-events` | `order-consumer-group` | ALL events | Main aggregated consumer |
| `order.created` | `order-created-consumer-group` | ORDER_CREATED | Selective subscription demo |
| `order.updated` | `order-updated-consumer-group` | ORDER_UPDATED | Selective subscription demo |
| `order.cancelled` | `order-cancelled-consumer-group` | ORDER_CANCELLED | Selective subscription demo |
| `order-events.DLT` | N/A | Failed messages | Dead Letter Topic |

### Why You See 2 Database Records Per Producer Event (Demo Behavior)

> **This is intentional demo behavior, not a bug — and it does NOT happen in real industry.**

When you create one order in the producer, you will notice **2 records appear** in this consumer's database:

| Record | `topicName` | `processingStatus` | Explanation |
|--------|------------|-------------------|-------------|
| 1st | `order-events` | `PROCESSED` | Consumed by the main listener (`order-consumer-group`) |
| 2nd | `order.created` | `SKIPPED_DUPLICATE` | Consumed by the specific listener (`order-created-consumer-group`) — same `eventId` already seen, so idempotency guard skips it |

**Why does this happen?** The producer publishes to BOTH `order-events` AND `order.created` for every ORDER_CREATED event. This consumer app has listeners on both topics (with different consumer groups), so it receives and records the event twice — once per topic.

**Is this how real industry works?** No. In production, each `@KafkaListener` in this demo represents a **completely separate microservice** deployed independently:

```
This demo (1 app, 2 listeners)        Real industry (4 separate services)
─────────────────────────────          ──────────────────────────────────
OrderEventConsumer                     order-processing-service  → 1 record per event
  ├── consumeAllOrderEvents()           inventory-service         → 1 record per event
  ├── consumeOrderCreatedEvents()       notification-service      → 1 record per event
  ├── consumeOrderUpdatedEvents()       refund-service            → 1 record per event
  └── consumeOrderCancelledEvents()
```

In real industry, **each service sees exactly 1 record per event in its own database**. The 2-records behavior in this demo is because we are simulating multiple services inside a single application to illustrate the selective subscription pattern without requiring you to run 4 separate apps.

The **idempotency guard** (`SKIPPED_DUPLICATE`) is still working correctly — it proves the same event was never processed twice even though it arrived from two different topics.

### Why Multiple Consumer Groups?

Each consumer group **independently tracks its own offset position**. This means:

```
Kafka Topic: order-events (partitions: 0, 1, 2)
                          │
           ┌──────────────┼──────────────┐
           │              │              │
           ▼              ▼              ▼
   order-consumer-group   shipping-group  analytics-group
   (this service)         (another svc)   (yet another svc)
   reads from offset 0    reads from       reads from
                          offset 0         offset 0
```

Each group gets a **full copy of every message**. Adding a new consumer service means just creating a new consumer group — the producer is completely unaware.

### Partition Key Strategy

The producer uses `orderNumber` as the Kafka message key. This guarantees:
- All events for the same order land on the **same partition**
- Events for the same order are processed in **strict chronological order**
- Different orders are processed in **parallel** across partitions

---

## 8. Key Patterns Implemented

### 1. Idempotent Consumer Pattern

**Problem:** Kafka provides *at-least-once* delivery. The same message may arrive multiple times (consumer restart, rebalance, broker retry).

**Solution:** Before processing, check if `eventId` was already stored. If yes — skip.

```
eventId = "550e8400-e29b-41d4-a716-446655440000"
existsByEventId(eventId) == true → SKIPPED_DUPLICATE (ack, don't re-process)
existsByEventId(eventId) == false → PROCESSED (execute business logic, save, ack)
```

**Why it matters:** Without idempotency, a consumer restart could trigger double inventory deductions, double refunds, or double emails.

### 2. Manual Acknowledgment (At-Least-Once Delivery)

**Problem:** Auto-commit advances the offset periodically, regardless of whether processing succeeded. A crash between auto-commit and processing = **lost message**.

**Solution:** `AckMode.MANUAL_IMMEDIATE` — offset committed ONLY after `ack.acknowledge()`.

```java
// Processing succeeds → commit offset → message "consumed"
eventProcessingService.processEvent(event, topic, partition, offset);
acknowledgment.acknowledge();  // ← offset committed here

// Processing fails → do NOT call acknowledge() → Kafka re-delivers
throw ex;  // ← DefaultErrorHandler handles retry/DLT
```

### 3. Dead Letter Topic (DLT)

**Problem:** Some messages are "poison pills" — they'll never process successfully (malformed JSON, schema mismatch, invalid business data).

**Solution:** After max retries, `DeadLetterPublishingRecoverer` sends the failed message to `order-events.DLT`.

```
Message fails processing →
  Retry 1 (1s delay) → fail →
  Retry 2 (2s delay) → fail →
  Retry 3 (4s delay) → fail →
  DeadLetterPublishingRecoverer → order-events.DLT
```

Operators can:
1. Inspect the DLT to understand what failed
2. Fix the consumer code
3. Replay messages from the DLT

### 4. Exponential Backoff Retry

**Problem:** Transient errors (DB timeout, downstream service briefly unavailable) should be retried, but immediate retry floods an already-struggling system.

**Solution:** `ExponentialBackOff` — each retry waits longer than the previous:

```
Attempt 1: immediate
Attempt 2: wait 1 second
Attempt 3: wait 2 seconds
Attempt 4: wait 4 seconds
→ DLT after max elapsed time
```

### 5. Non-Retryable Exception Classification

Some exceptions should go directly to DLT without retrying:

```java
errorHandler.addNotRetryableExceptions(
    IllegalArgumentException.class,  // invalid data — retrying won't help
    IllegalStateException.class       // unrecoverable state
);
```

This prevents "poison pill" messages from blocking the consumer indefinitely.

### 6. Concurrent Consumers

Three parallel consumer threads (matching the 3 Kafka partitions):

```
Partition 0 → Consumer Thread 1 → processes orders A, D, G, ...
Partition 1 → Consumer Thread 2 → processes orders B, E, H, ...
Partition 2 → Consumer Thread 3 → processes orders C, F, I, ...
```

Throughput scales linearly with partition count.

---

## 9. Quick Start

### Prerequisites

- Java 17+
- Maven 3.6+
- Apache Kafka running on `localhost:9092`

### Option A: Docker Kafka (Recommended)

```bash
# Start Kafka using KRaft mode (no ZooKeeper required)
docker run -d --name kafka \
  -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

Or using the producer's Docker Compose (if available):
```bash
cd ../springboot-kafka-producer
docker-compose up -d
```

### Option B: Run the Full Stack

**Terminal 1 — Start Kafka:**
```bash
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

**Terminal 2 — Start the Producer (port 8080):**
```bash
cd ../springboot-kafka-producer
mvn spring-boot:run
```

**Terminal 3 — Start this Consumer (port 8081):**
```bash
cd springboot-kafka-consumer
mvn spring-boot:run
```

### Verify it's Running

```bash
# Consumer health
curl http://localhost:8081/actuator/health

# Swagger UI
# Open browser: http://localhost:8081/swagger-ui.html

# H2 Database Console (see consumed events)
# Open browser: http://localhost:8081/h2-console
# JDBC URL: jdbc:h2:mem:consumerdb
# Username: sa | Password: password
```

### Produce Some Events

Use the **Producer's Swagger UI** at `http://localhost:8080/swagger-ui.html`:

1. **POST** `/api/v1/orders` — Create a new order
2. **PUT** `/api/v1/orders/{orderNumber}/status` — Update order status (to CONFIRMED, SHIPPED, etc.)
3. **POST** `/api/v1/orders/{orderNumber}/cancel` — Cancel an order

Then check the **Consumer's API** at `http://localhost:8081/swagger-ui.html` to see the events were consumed.

### PowerShell Example

```powershell
# Check consumer summary statistics
Invoke-RestMethod -Uri "http://localhost:8081/api/v1/events/summary" -Method GET | ConvertTo-Json -Depth 5

# Get all consumed events
Invoke-RestMethod -Uri "http://localhost:8081/api/v1/events" -Method GET | ConvertTo-Json -Depth 5

# Get events for a specific order
Invoke-RestMethod -Uri "http://localhost:8081/api/v1/events/order/ORD-20240115-001" -Method GET | ConvertTo-Json -Depth 5
```

---

## 10. Swagger UI Testing Guide

### Access Swagger UI

Open **[http://localhost:8081/swagger-ui.html](http://localhost:8081/swagger-ui.html)** in your browser.

### Testing Workflow

**Step 1 — GET `/api/v1/events/summary`**
- Click "Try it out" → Execute
- View total events, success rate, breakdown by type and topic
- If `totalEventsReceived = 0`, start the producer and publish some events

**Step 2 — GET `/api/v1/events`**
- Returns all consumed events from the H2 database
- Each event shows `processingStatus`: `PROCESSED`, `SKIPPED_DUPLICATE`, or `FAILED`

**Step 3 — GET `/api/v1/events/order/{orderNumber}`**
- Enter an orderNumber from the producer
- See the full lifecycle: CREATED → UPDATED → SHIPPED → DELIVERED

**Step 4 — GET `/api/v1/events/status/SKIPPED_DUPLICATE`**
- After publishing an event to both `order-events` AND `order.created` topics,
  the second consumption is recorded as `SKIPPED_DUPLICATE`

**Step 5 — GET `/api/v1/events/topic/order-events`**
- See only events consumed from the aggregated topic

**Step 6 — GET `/api/v1/events/type/ORDER_CREATED`**
- Filter to see only order creation events

### H2 Console — Direct Database Inspection

URL: **[http://localhost:8081/h2-console](http://localhost:8081/h2-console)**
- JDBC URL: `jdbc:h2:mem:consumerdb`
- Username: `sa` | Password: `password`

Useful SQL queries:
```sql
-- All consumed events
SELECT * FROM CONSUMED_EVENTS ORDER BY CONSUMED_AT DESC;

-- Count by processing status
SELECT PROCESSING_STATUS, COUNT(*) FROM CONSUMED_EVENTS GROUP BY PROCESSING_STATUS;

-- Full lifecycle for an order
SELECT EVENT_TYPE, ORDER_STATUS, PROCESSING_STATUS, CONSUMED_AT 
FROM CONSUMED_EVENTS 
WHERE ORDER_NUMBER = 'ORD-20240115-001' 
ORDER BY CONSUMED_AT;

-- Failed events with error details
SELECT EVENT_ID, ORDER_NUMBER, PROCESSING_ERROR, CONSUMED_AT 
FROM CONSUMED_EVENTS 
WHERE PROCESSING_STATUS = 'FAILED';
```

---

## 11. Running Tests

### Run All Tests

```bash
mvn test
```

### Run Specific Test Classes

```bash
# Unit tests only (fast, no Kafka)
mvn test -Dtest=EventProcessingServiceTest
mvn test -Dtest=OrderEventConsumerTest
mvn test -Dtest=OrderEventControllerTest

# Integration tests (uses EmbeddedKafka, slower)
mvn test -Dtest=KafkaConsumerIntegrationTest
```

### PowerShell

```powershell
# All tests
mvn test

# Unit tests only
mvn test "-Dtest=EventProcessingServiceTest,OrderEventConsumerTest,OrderEventControllerTest"

# Just integration tests
mvn test "-Dtest=KafkaConsumerIntegrationTest"
```

### Test Coverage Summary

| Test Class | Type | What It Tests |
|-----------|------|--------------|
| `EventProcessingServiceTest` | Unit (Mockito) | Idempotency, event saving, query methods, summary stats |
| `OrderEventConsumerTest` | Unit (Mockito) | Listener method delegation, ack/no-ack behavior, error re-throw |
| `OrderEventControllerTest` | Web Layer (`@WebMvcTest`) | HTTP status codes, request routing, error responses |
| `KafkaConsumerIntegrationTest` | Integration (`@EmbeddedKafka`) | Full E2E: produce → consume → persist → verify |

### Test Architecture

```
OrderEventConsumerTest     (Mockito — no Kafka needed)
        │
        ▼ mocks
EventProcessingService
        │
OrderEventControllerTest   (@WebMvcTest — no Kafka, no DB)
        │
        ▼ mocks
EventProcessingService
        │
EventProcessingServiceTest (Mockito — no Kafka, mock DB)
        │
        ▼ mocks
ConsumedEventRepository
        │
KafkaConsumerIntegrationTest (@EmbeddedKafka — real Kafka, real DB)
        │
        ▼ tests full pipeline
OrderEventConsumer → EventProcessingService → H2 Database
```

---

## 12. Advantages & Industry Best Practices Applied

### 1. Idempotent Consumer Pattern
**What:** Every event is checked for duplicate `eventId` before processing.  
**Why:** Kafka guarantees *at-least-once* delivery — duplicates WILL happen. Idempotency ensures the same event never causes double side effects (double charges, double emails, double inventory updates).

### 2. Manual Acknowledgment (At-Least-Once Semantics)
**What:** Kafka offsets are committed ONLY after successful processing.  
**Why:** If the consumer crashes before acknowledging, Kafka re-delivers the message. Combined with idempotency, this achieves *effectively-once* processing without the complexity of Kafka transactions.

### 3. Dead Letter Topic (DLT)
**What:** Permanently failed messages (after retries) are forwarded to `order-events.DLT`.  
**Why:** Prevents a single bad message from blocking the consumer forever. Operations team can inspect and replay DLT messages after root cause analysis.

### 4. Exponential Backoff Retry
**What:** Each retry waits exponentially longer (1s, 2s, 4s, ...).  
**Why:** Transient failures (brief DB outage, brief downstream unavailability) resolve quickly. Immediate retry would flood an already-struggling system. Exponential backoff gives time for recovery without blocking indefinitely.

### 5. Non-Retryable Exception Classification
**What:** `IllegalArgumentException`, `IllegalStateException` → go directly to DLT.  
**Why:** Some failures (invalid data, schema violations) will never succeed on retry. Sending directly to DLT saves time and avoids polluting retry queues.

### 6. Concurrent Consumers (3 threads)
**What:** `factory.setConcurrency(3)` — matches the 3 Kafka partitions.  
**Why:** Maximizes throughput. Each thread processes independently; different orders are processed in parallel. The partition key (orderNumber) ensures ordering within a single order's events.

### 7. Full Audit Trail
**What:** Every consumed event is persisted with the full payload + Kafka metadata + processing outcome.  
**Why:** Enables post-hoc analysis, compliance auditing, debugging of production issues, and proof of event receipt for SLA monitoring.

### 8. Consumer Group Isolation
**What:** Each topic type has its own consumer group (`order-consumer-group`, `order-created-consumer-group`, etc.).  
**Why:** Groups advance their offsets independently. A lag in one group doesn't affect others. Enables selective restart and reprocessing.

### 9. `@JsonIgnoreProperties(ignoreUnknown = true)` on OrderEvent
**What:** Unknown JSON fields are silently ignored during deserialization.  
**Why:** Enables the producer to add new fields to events without breaking the consumer (forward compatibility). This is the **Consumer-Driven Contracts** principle.

### 10. Structured Logging
**What:** All log messages include `eventId`, `orderNumber`, `topic`, `partition`, `offset`.  
**Why:** In production, these fields are indexed in a log aggregation system (ELK, Splunk, Datadog), enabling instant lookup of any event's processing history.

---

## 13. Scaling to Production

### 1. Scale Consumer Instances Horizontally

Each instance joins the same consumer group and handles a subset of partitions:

```
order-consumer-group
  ├── Instance 1 → Partition 0
  ├── Instance 2 → Partition 1
  └── Instance 3 → Partition 2
```

```bash
# Scale with Docker Compose
docker-compose up --scale kafka-consumer=6
# Kafka rebalances: each instance handles fewer partitions
```

**Rule of thumb:** Maximum effective instances = number of partitions.  
**Action:** Increase partition count BEFORE scaling consumers.

### 2. Replace H2 with a Production Database

In `application-prod.yml`:
```yaml
spring:
  datasource:
    url: jdbc:postgresql://db-host:5432/consumerdb
    username: ${DB_USER}
    password: ${DB_PASSWORD}
  jpa:
    hibernate:
      ddl-auto: validate   # Never use create-drop in production!
```

Add index on `event_id` for fast idempotency checks:
```sql
CREATE UNIQUE INDEX idx_event_id ON consumed_events (event_id);
```

### 3. Tune Consumer Configuration for Throughput

```yaml
spring:
  kafka:
    consumer:
      properties:
        max.poll.records: 500       # Process more records per poll
        fetch.min.bytes: 1048576    # 1MB minimum fetch size
        fetch.max.wait.ms: 500      # Wait up to 500ms to batch records
    listener:
      concurrency: 6                # Match partition count
```

### 4. Add Schema Registry (Avro / Protobuf)

Instead of JSON with `@JsonIgnoreProperties`, use Apache Avro with Schema Registry:
- **Producer** registers schema → **Consumer** auto-fetches it
- Enforces schema evolution rules (backward/forward compatible changes only)
- Catches breaking changes at publish time, not at consume time

```xml
<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-avro-serializer</artifactId>
</dependency>
```

### 5. Implement Observability

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
```

Key Kafka consumer metrics to monitor:
- `kafka.consumer.records-lag` — how far behind the consumer is
- `kafka.consumer.fetch-rate` — messages consumed per second
- `kafka.consumer.commit-rate` — successful offset commits per second

Set alerts:
- Consumer lag > 10,000 messages → alert (consumer falling behind)
- Error rate > 1% → alert (processing issues)
- No events processed in 5 minutes → alert (consumer may be stuck)

### 6. Outbox + DLT Replay Mechanism

For handling DLT messages in production:

```bash
# List messages in DLT
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events.DLT \
  --from-beginning

# Replay DLT to original topic (after fixing the bug)
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group dlt-replayer-group \
  --topic order-events.DLT \
  --reset-offsets --to-earliest \
  --execute
```

### 7. Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-consumer
spec:
  replicas: 3                    # One per partition (start)
  template:
    spec:
      containers:
        - name: kafka-consumer
          image: your-registry/springboot-kafka-consumer:1.0.0
          env:
            - name: SPRING_KAFKA_BOOTSTRAP_SERVERS
              value: kafka-service:9092
          readinessProbe:
            httpGet:
              path: /actuator/health
              port: 8081
```

### 8. Security (Production Checklist)

- [ ] Enable **SASL/SSL** authentication for Kafka connections
- [ ] Use **Vault** or **AWS Secrets Manager** for credentials
- [ ] Restrict `JsonDeserializer.TRUSTED_PACKAGES` to your exact package
- [ ] Enable **mTLS** between consumer and broker
- [ ] Set up **network policies** to restrict Kafka access

---

## 14. Key Configuration Reference

### Consumer Configuration (`application.yml`)

| Property | Value | Explanation |
|----------|-------|-------------|
| `server.port` | `8081` | Avoids conflict with producer on 8080 |
| `spring.kafka.consumer.group-id` | `order-consumer-group` | Consumer group identifier |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | Read from beginning on first start |
| `spring.kafka.consumer.enable-auto-commit` | `false` | Manual acknowledgment mode |
| `spring.kafka.listener.ack-mode` | `MANUAL_IMMEDIATE` | Commit offset immediately when ack() called |
| `spring.kafka.listener.concurrency` | `3` | Concurrent consumer threads (= partition count) |
| `app.kafka.consumer.max-retries` | `3` | Max retry attempts before DLT |
| `app.kafka.consumer.initial-backoff-ms` | `1000` | First retry delay: 1 second |
| `app.kafka.consumer.backoff-multiplier` | `2.0` | Delay doubles each retry |
| `app.kafka.consumer.max-backoff-ms` | `10000` | Max delay: 10 seconds |

### Topic Names (must match producer)

| Property | Topic Name | Description |
|----------|-----------|-------------|
| `app.kafka.topics.order-events` | `order-events` | Aggregated — all event types |
| `app.kafka.topics.order-created` | `order.created` | ORDER_CREATED events only |
| `app.kafka.topics.order-updated` | `order.updated` | ORDER_UPDATED events only |
| `app.kafka.topics.order-cancelled` | `order.cancelled` | ORDER_CANCELLED events only |
| `app.kafka.topics.dead-letter` | `order-events.DLT` | Failed messages (Dead Letter Topic) |

---

## Related Projects

> **This consumer is the companion service to `springboot-kafka-producer`.**
> Both projects must run simultaneously (on different ports) with a shared Kafka broker to see the full event-driven flow end-to-end.

| Service | Port | Swagger UI | GitHub / Local Path | Purpose |
|---------|------|-----------|---------------------|---------|
| **springboot-kafka-producer** | `8080` | [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html) | `../springboot-kafka-producer` | **Publishes** Order events to Kafka topics |
| **springboot-kafka-consumer** | `8081` | [http://localhost:8081/swagger-ui.html](http://localhost:8081/swagger-ui.html) | `../springboot-kafka-consumer` ← *this project* | **Consumes** and processes Order events |
| **Apache Kafka Broker** | `9092` | — | Docker (see Quick Start §9) | Message broker connecting both services |

### Why Different Ports?

Both projects are **independent Spring Boot applications** and must each listen on their own HTTP port:

```
Developer Browser
      │
      ├── http://localhost:8080  →  springboot-kafka-producer  (REST API for creating orders)
      │
      └── http://localhost:8081  →  springboot-kafka-consumer  (REST API for querying consumed events)

      Both services connect to:
      localhost:9092  →  Apache Kafka Broker  (the message bus between them)
```

They **do not call each other directly** — Kafka is the only connection between them.

### Full Stack Quick Start (All Three Components)

```bash
# Step 1 — Start Kafka broker (Docker)
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest

# Step 2 — Start the PRODUCER (Terminal 2, port 8080)
cd ../springboot-kafka-producer
mvn spring-boot:run

# Step 3 — Start this CONSUMER (Terminal 3, port 8081)
cd ../springboot-kafka-consumer
mvn spring-boot:run
```

### End-to-End Test Workflow

| Step | Where | Action |
|------|-------|--------|
| 1 | Producer Swagger `http://localhost:8080/swagger-ui.html` | `POST /api/v1/orders` — create an order |
| 2 | Producer Swagger | `PUT /api/v1/orders/{orderNumber}/status` — update to CONFIRMED, SHIPPED |
| 3 | Producer Swagger | `POST /api/v1/orders/{orderNumber}/cancel` — cancel the order |
| 4 | Consumer Swagger `http://localhost:8081/swagger-ui.html` | `GET /api/v1/events` — see all consumed events |
| 5 | Consumer Swagger | `GET /api/v1/events/order/{orderNumber}` — trace the full lifecycle |
| 6 | Consumer Swagger | `GET /api/v1/events/summary` — view success rate and statistics |

---

*Built with Spring Boot 3.4 · Apache Kafka · Java 17 · Industry Best Practices*
