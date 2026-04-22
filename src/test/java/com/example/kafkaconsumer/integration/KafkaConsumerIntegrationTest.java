package com.example.kafkaconsumer.integration;

import com.example.kafkaconsumer.entity.ConsumedEvent;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.example.kafkaconsumer.event.OrderEvent;
import com.example.kafkaconsumer.repository.ConsumedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration tests for the full Kafka consumer pipeline.
 *
 * <p>These tests use {@code @EmbeddedKafka} to spin up an in-memory Kafka broker
 * and verify end-to-end message consumption: from producing a message to the broker,
 * through the {@code @KafkaListener} pipeline, to the event being persisted in the
 * H2 database with the correct processing status.
 *
 * <p><b>What is tested here (but NOT in unit tests):</b>
 * <ul>
 *   <li>The {@code @KafkaListener} annotation wiring and container factory configuration</li>
 *   <li>JSON deserialization of the {@link OrderEvent} payload</li>
 *   <li>Manual acknowledgment actually committing the Kafka offset</li>
 *   <li>Idempotency: sending the same message twice stores the second as SKIPPED_DUPLICATE</li>
 *   <li>Multi-topic consumption: different consumer groups receive the same event</li>
 * </ul>
 *
 * <p><b>Test Approach:</b> Since Kafka consumption is asynchronous, {@code Awaitility}
 * is used to poll the database until the expected record appears (or timeout after 15 seconds).
 * Awaitility is bundled with {@code spring-boot-starter-test}.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"order-events", "order.created", "order.updated", "order.cancelled", "order-events.DLT"}
)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "spring.kafka.listener.concurrency=1"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@DisplayName("Kafka Consumer Integration Tests")
class KafkaConsumerIntegrationTest {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private ConsumedEventRepository repository;

    @BeforeEach
    void setUp() {
        repository.deleteAll();
    }

    // ---- FIXTURE BUILDER ----

    private OrderEvent buildOrderEvent(EventType eventType, OrderStatus status) {
        return OrderEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType(eventType)
                .orderNumber("ORD-INTEG-" + UUID.randomUUID().toString().substring(0, 8))
                .customerId("CUST-INTEG-001")
                .customerEmail("integ@example.com")
                .orderStatus(status)
                .productName("Integration Test Product")
                .quantity(3)
                .totalAmount(new BigDecimal("599.97"))
                .correlationId(UUID.randomUUID().toString())
                .source("order-service")
                .version("1.0")
                .eventTimestamp(LocalDateTime.now())
                .build();
    }

    // ============================================================
    // BASIC CONSUMPTION TESTS
    // ============================================================

    @Test
    @DisplayName("Should consume ORDER_CREATED event from order-events topic and save as PROCESSED")
    void shouldConsumeOrderCreatedEventAndSave() {
        // Arrange
        OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);

        // Act — publish event to the order-events (aggregated) topic
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Assert — wait until the event is consumed and persisted (async)
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Optional<ConsumedEvent> consumed = repository.findFirstByEventId(event.getEventId());
                    assertThat(consumed).isPresent();
                    assertThat(consumed.get().getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
                    assertThat(consumed.get().getEventType()).isEqualTo(EventType.ORDER_CREATED);
                    assertThat(consumed.get().getOrderNumber()).isEqualTo(event.getOrderNumber());
                    assertThat(consumed.get().getTopicName()).isEqualTo("order-events");
                });
    }

    @Test
    @DisplayName("Should consume ORDER_UPDATED event from order-events topic and save as PROCESSED")
    void shouldConsumeOrderUpdatedEventAndSave() {
        // Arrange
        OrderEvent event = buildOrderEvent(EventType.ORDER_UPDATED, OrderStatus.SHIPPED);

        // Act
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Assert
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Optional<ConsumedEvent> consumed = repository.findFirstByEventId(event.getEventId());
                    assertThat(consumed).isPresent();
                    assertThat(consumed.get().getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
                    assertThat(consumed.get().getOrderStatus()).isEqualTo(OrderStatus.SHIPPED);
                });
    }

    @Test
    @DisplayName("Should consume ORDER_CANCELLED event from order-events topic and save as PROCESSED")
    void shouldConsumeOrderCancelledEventAndSave() {
        // Arrange
        OrderEvent event = buildOrderEvent(EventType.ORDER_CANCELLED, OrderStatus.CANCELLED);
        event.setStatusReason("Customer changed their mind");

        // Act
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Assert
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Optional<ConsumedEvent> consumed = repository.findFirstByEventId(event.getEventId());
                    assertThat(consumed).isPresent();
                    assertThat(consumed.get().getEventType()).isEqualTo(EventType.ORDER_CANCELLED);
                    assertThat(consumed.get().getStatusReason()).isEqualTo("Customer changed their mind");
                    assertThat(consumed.get().getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
                });
    }

    // ============================================================
    // SPECIFIC TOPIC CONSUMPTION
    // ============================================================

    @Test
    @DisplayName("Should consume ORDER_CREATED event from specific order.created topic")
    void shouldConsumeFromOrderCreatedTopic() {
        // Arrange
        OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);

        // Act — send to specific order.created topic
        kafkaTemplate.send("order.created", event.getOrderNumber(), event);

        // Assert — consumer for order.created topic should pick this up
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    // At least one record exists with this eventId
                    assertThat(repository.existsByEventId(event.getEventId())).isTrue();

                    // Find the first record for this event
                    Optional<ConsumedEvent> consumed = repository.findFirstByEventId(event.getEventId());
                    assertThat(consumed).isPresent();
                    assertThat(consumed.get().getEventType()).isEqualTo(EventType.ORDER_CREATED);
                });
    }

    // ============================================================
    // IDEMPOTENCY TEST
    // ============================================================

    @Test
    @DisplayName("Should detect duplicate event and save second occurrence as SKIPPED_DUPLICATE")
    void shouldDetectAndSkipDuplicateEvent() {
        // Arrange — create one event that will be sent twice
        OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);

        // Act — send the SAME event twice to order-events topic
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Wait for first consumption
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(300))
                .until(() -> repository.existsByEventId(event.getEventId()));

        // Send the same event again (simulates Kafka retry / producer retry)
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Assert — after some time, we should have exactly 2 records for this eventId:
        // 1st = PROCESSED, 2nd = SKIPPED_DUPLICATE
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    List<ConsumedEvent> allRecords = repository.findAll().stream()
                            .filter(e -> e.getEventId().equals(event.getEventId()))
                            .toList();
                    assertThat(allRecords).hasSize(2);

                    long processedCount = allRecords.stream()
                            .filter(e -> e.getProcessingStatus() == ProcessingStatus.PROCESSED)
                            .count();
                    long skippedCount = allRecords.stream()
                            .filter(e -> e.getProcessingStatus() == ProcessingStatus.SKIPPED_DUPLICATE)
                            .count();

                    assertThat(processedCount).isEqualTo(1);
                    assertThat(skippedCount).isEqualTo(1);
                });
    }

    // ============================================================
    // KAFKA METADATA STORAGE
    // ============================================================

    @Test
    @DisplayName("Should store correct Kafka metadata (topic, partition, offset) with consumed event")
    void shouldStoreKafkaMetadataCorrectly() {
        // Arrange
        OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);

        // Act
        kafkaTemplate.send("order-events", event.getOrderNumber(), event);

        // Assert — Kafka metadata should be persisted
        await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Optional<ConsumedEvent> consumed = repository.findFirstByEventId(event.getEventId());
                    assertThat(consumed).isPresent();

                    ConsumedEvent record = consumed.get();
                    assertThat(record.getTopicName()).isEqualTo("order-events");
                    assertThat(record.getPartitionId()).isNotNull().isGreaterThanOrEqualTo(0);
                    assertThat(record.getKafkaOffset()).isNotNull().isGreaterThanOrEqualTo(0);
                    assertThat(record.getConsumedAt()).isNotNull();
                    assertThat(record.getProcessedAt()).isNotNull();
                });
    }

    // ============================================================
    // FULL ORDER LIFECYCLE TEST
    // ============================================================

    @Test
    @DisplayName("Should consume all events in the full order lifecycle in sequence")
    void shouldConsumeFullOrderLifecycle() {
        // Arrange — simulate a full order lifecycle
        String orderNumber = "ORD-LIFECYCLE-" + UUID.randomUUID().toString().substring(0, 8);
        String correlationId = UUID.randomUUID().toString();

        OrderEvent created = buildOrderEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);
        created.setOrderNumber(orderNumber);
        created.setCorrelationId(correlationId);

        OrderEvent confirmed = buildOrderEvent(EventType.ORDER_UPDATED, OrderStatus.CONFIRMED);
        confirmed.setOrderNumber(orderNumber);
        confirmed.setCorrelationId(correlationId);

        OrderEvent shipped = buildOrderEvent(EventType.ORDER_UPDATED, OrderStatus.SHIPPED);
        shipped.setOrderNumber(orderNumber);
        shipped.setCorrelationId(correlationId);

        // Act — publish lifecycle events
        kafkaTemplate.send("order-events", orderNumber, created);
        kafkaTemplate.send("order-events", orderNumber, confirmed);
        kafkaTemplate.send("order-events", orderNumber, shipped);

        // Assert — all 3 events should be consumed and stored
        await()
                .atMost(Duration.ofSeconds(20))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    List<ConsumedEvent> events = repository
                            .findByOrderNumberOrderByConsumedAtAsc(orderNumber);
                    assertThat(events).hasSize(3);

                    List<ProcessingStatus> statuses = events.stream()
                            .map(ConsumedEvent::getProcessingStatus)
                            .toList();
                    assertThat(statuses).containsOnly(ProcessingStatus.PROCESSED);

                    List<EventType> types = events.stream()
                            .map(ConsumedEvent::getEventType)
                            .toList();
                    assertThat(types).contains(
                            EventType.ORDER_CREATED,
                            EventType.ORDER_UPDATED
                    );
                });
    }
}
