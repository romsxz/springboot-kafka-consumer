package com.example.kafkaconsumer.service;

import com.example.kafkaconsumer.dto.ConsumedEventResponse;
import com.example.kafkaconsumer.dto.EventSummaryResponse;
import com.example.kafkaconsumer.entity.ConsumedEvent;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.example.kafkaconsumer.event.OrderEvent;
import com.example.kafkaconsumer.exception.EventNotFoundException;
import com.example.kafkaconsumer.repository.ConsumedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link EventProcessingService}.
 *
 * <p>These tests use Mockito to mock the {@link ConsumedEventRepository},
 * verifying the service's business logic in complete isolation from the
 * database and Kafka infrastructure.
 *
 * <p><b>Key scenarios tested:</b>
 * <ul>
 *   <li>New event → processed and saved with PROCESSED status</li>
 *   <li>Duplicate event → skipped and saved with SKIPPED_DUPLICATE status</li>
 *   <li>Failed event → saved with FAILED status and error message</li>
 *   <li>Query methods → delegate correctly to repository</li>
 *   <li>Summary statistics → aggregated correctly from repository counts</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("EventProcessingService Unit Tests")
class EventProcessingServiceTest {

    @Mock
    private ConsumedEventRepository repository;

    @InjectMocks
    private EventProcessingService service;

    private static final String TEST_TOPIC = "order-events";
    private static final int TEST_PARTITION = 0;
    private static final long TEST_OFFSET = 42L;

    // ============================================================
    // TEST FIXTURE BUILDER
    // ============================================================

    private OrderEvent buildOrderEvent(EventType eventType) {
        return OrderEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType(eventType)
                .orderNumber("ORD-TEST-001")
                .customerId("CUST-001")
                .customerEmail("customer@example.com")
                .orderStatus(OrderStatus.PENDING)
                .productName("Laptop Pro X")
                .quantity(2)
                .totalAmount(new BigDecimal("2499.98"))
                .correlationId(UUID.randomUUID().toString())
                .source("order-service")
                .version("1.0")
                .eventTimestamp(LocalDateTime.now())
                .build();
    }

    private ConsumedEvent buildConsumedEvent(OrderEvent event, ProcessingStatus status) {
        return ConsumedEvent.builder()
                .id(1L)
                .eventId(event.getEventId())
                .eventType(event.getEventType())
                .orderNumber(event.getOrderNumber())
                .customerId(event.getCustomerId())
                .customerEmail(event.getCustomerEmail())
                .orderStatus(event.getOrderStatus())
                .productName(event.getProductName())
                .quantity(event.getQuantity())
                .totalAmount(event.getTotalAmount())
                .correlationId(event.getCorrelationId())
                .source(event.getSource())
                .version(event.getVersion())
                .topicName(TEST_TOPIC)
                .partitionId(TEST_PARTITION)
                .kafkaOffset(TEST_OFFSET)
                .processingStatus(status)
                .processedAt(LocalDateTime.now())
                .build();
    }

    // ============================================================
    // PROCESS EVENT TESTS
    // ============================================================

    @Nested
    @DisplayName("processEvent()")
    class ProcessEventTests {

        @Test
        @DisplayName("Should process and save a new event with PROCESSED status")
        void shouldProcessNewEvent() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED);
            ConsumedEvent savedEvent = buildConsumedEvent(event, ProcessingStatus.PROCESSED);

            when(repository.existsByEventId(event.getEventId())).thenReturn(false);
            when(repository.save(any(ConsumedEvent.class))).thenReturn(savedEvent);

            // Act
            ConsumedEvent result = service.processEvent(event, TEST_TOPIC, TEST_PARTITION, TEST_OFFSET);

            // Assert
            assertThat(result).isNotNull();
            assertThat(result.getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
            assertThat(result.getEventId()).isEqualTo(event.getEventId());

            // Verify idempotency check was performed
            verify(repository).existsByEventId(event.getEventId());

            // Verify the entity was saved with correct data
            ArgumentCaptor<ConsumedEvent> captor = ArgumentCaptor.forClass(ConsumedEvent.class);
            verify(repository).save(captor.capture());

            ConsumedEvent captured = captor.getValue();
            assertThat(captured.getEventId()).isEqualTo(event.getEventId());
            assertThat(captured.getEventType()).isEqualTo(EventType.ORDER_CREATED);
            assertThat(captured.getOrderNumber()).isEqualTo("ORD-TEST-001");
            assertThat(captured.getTopicName()).isEqualTo(TEST_TOPIC);
            assertThat(captured.getPartitionId()).isEqualTo(TEST_PARTITION);
            assertThat(captured.getKafkaOffset()).isEqualTo(TEST_OFFSET);
            assertThat(captured.getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
            assertThat(captured.getProcessedAt()).isNotNull();
        }

        @Test
        @DisplayName("Should skip duplicate event and save with SKIPPED_DUPLICATE status")
        void shouldSkipDuplicateEvent() {
            // Arrange — simulate an already-processed event
            OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED);
            ConsumedEvent skippedEvent = buildConsumedEvent(event, ProcessingStatus.SKIPPED_DUPLICATE);

            when(repository.existsByEventId(event.getEventId())).thenReturn(true);
            when(repository.save(any(ConsumedEvent.class))).thenReturn(skippedEvent);

            // Act
            ConsumedEvent result = service.processEvent(event, TEST_TOPIC, TEST_PARTITION, TEST_OFFSET);

            // Assert — skipped duplicate should be returned
            assertThat(result).isNotNull();
            assertThat(result.getProcessingStatus()).isEqualTo(ProcessingStatus.SKIPPED_DUPLICATE);

            // Verify save was still called (we record the skip)
            verify(repository).save(any(ConsumedEvent.class));

            // Verify the saved entity has SKIPPED_DUPLICATE status
            ArgumentCaptor<ConsumedEvent> captor = ArgumentCaptor.forClass(ConsumedEvent.class);
            verify(repository).save(captor.capture());
            assertThat(captor.getValue().getProcessingStatus()).isEqualTo(ProcessingStatus.SKIPPED_DUPLICATE);
        }

        @Test
        @DisplayName("Should set processedAt timestamp on successful processing")
        void shouldSetProcessedAtTimestamp() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_UPDATED);
            ConsumedEvent savedEvent = buildConsumedEvent(event, ProcessingStatus.PROCESSED);

            when(repository.existsByEventId(event.getEventId())).thenReturn(false);
            when(repository.save(any(ConsumedEvent.class))).thenReturn(savedEvent);

            // Act
            service.processEvent(event, TEST_TOPIC, TEST_PARTITION, TEST_OFFSET);

            // Assert
            ArgumentCaptor<ConsumedEvent> captor = ArgumentCaptor.forClass(ConsumedEvent.class);
            verify(repository).save(captor.capture());
            assertThat(captor.getValue().getProcessedAt()).isNotNull();
        }

        @Test
        @DisplayName("Should store all Kafka metadata (topic, partition, offset) correctly")
        void shouldStoreKafkaMetadata() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_CANCELLED);
            String topic = "order.cancelled";
            int partition = 2;
            long offset = 999L;

            ConsumedEvent savedEvent = buildConsumedEvent(event, ProcessingStatus.PROCESSED);
            when(repository.existsByEventId(event.getEventId())).thenReturn(false);
            when(repository.save(any(ConsumedEvent.class))).thenReturn(savedEvent);

            // Act
            service.processEvent(event, topic, partition, offset);

            // Assert Kafka metadata is captured correctly
            ArgumentCaptor<ConsumedEvent> captor = ArgumentCaptor.forClass(ConsumedEvent.class);
            verify(repository).save(captor.capture());

            ConsumedEvent captured = captor.getValue();
            assertThat(captured.getTopicName()).isEqualTo(topic);
            assertThat(captured.getPartitionId()).isEqualTo(partition);
            assertThat(captured.getKafkaOffset()).isEqualTo(offset);
        }
    }

    // ============================================================
    // SAVE FAILED EVENT TESTS
    // ============================================================

    @Nested
    @DisplayName("saveFailedEvent()")
    class SaveFailedEventTests {

        @Test
        @DisplayName("Should save failed event with FAILED status and error message")
        void shouldSaveFailedEventWithErrorMessage() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED);
            String errorMessage = "Database connection timeout";
            ConsumedEvent failedEvent = buildConsumedEvent(event, ProcessingStatus.FAILED);
            failedEvent.setProcessingError(errorMessage);

            when(repository.save(any(ConsumedEvent.class))).thenReturn(failedEvent);

            // Act
            ConsumedEvent result = service.saveFailedEvent(event, TEST_TOPIC, TEST_PARTITION, TEST_OFFSET, errorMessage);

            // Assert
            assertThat(result).isNotNull();
            assertThat(result.getProcessingStatus()).isEqualTo(ProcessingStatus.FAILED);
            assertThat(result.getProcessingError()).isEqualTo(errorMessage);

            ArgumentCaptor<ConsumedEvent> captor = ArgumentCaptor.forClass(ConsumedEvent.class);
            verify(repository).save(captor.capture());

            ConsumedEvent captured = captor.getValue();
            assertThat(captured.getProcessingStatus()).isEqualTo(ProcessingStatus.FAILED);
            assertThat(captured.getProcessingError()).isEqualTo(errorMessage);
            assertThat(captured.getProcessedAt()).isNotNull();
        }
    }

    // ============================================================
    // QUERY TESTS
    // ============================================================

    @Nested
    @DisplayName("getEventById()")
    class GetEventByIdTests {

        @Test
        @DisplayName("Should return event response when found by ID")
        void shouldReturnEventWhenFound() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_CREATED);
            ConsumedEvent entity = buildConsumedEvent(event, ProcessingStatus.PROCESSED);
            entity.setId(1L);

            when(repository.findById(1L)).thenReturn(Optional.of(entity));

            // Act
            ConsumedEventResponse result = service.getEventById(1L);

            // Assert
            assertThat(result).isNotNull();
            assertThat(result.getId()).isEqualTo(1L);
            assertThat(result.getEventId()).isEqualTo(event.getEventId());
            assertThat(result.getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
        }

        @Test
        @DisplayName("Should throw EventNotFoundException when ID does not exist")
        void shouldThrowWhenNotFound() {
            // Arrange
            when(repository.findById(999L)).thenReturn(Optional.empty());

            // Act & Assert
            assertThatThrownBy(() -> service.getEventById(999L))
                    .isInstanceOf(EventNotFoundException.class)
                    .hasMessageContaining("999");
        }
    }

    @Nested
    @DisplayName("getEventByEventId()")
    class GetEventByEventIdTests {

        @Test
        @DisplayName("Should return event response when found by Kafka eventId")
        void shouldReturnEventWhenFoundByEventId() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_UPDATED);
            ConsumedEvent entity = buildConsumedEvent(event, ProcessingStatus.PROCESSED);

            when(repository.findFirstByEventId(event.getEventId())).thenReturn(Optional.of(entity));

            // Act
            ConsumedEventResponse result = service.getEventByEventId(event.getEventId());

            // Assert
            assertThat(result).isNotNull();
            assertThat(result.getEventId()).isEqualTo(event.getEventId());
        }

        @Test
        @DisplayName("Should throw EventNotFoundException when eventId does not exist")
        void shouldThrowWhenEventIdNotFound() {
            // Arrange
            String unknownId = UUID.randomUUID().toString();
            when(repository.findFirstByEventId(unknownId)).thenReturn(Optional.empty());

            // Act & Assert
            assertThatThrownBy(() -> service.getEventByEventId(unknownId))
                    .isInstanceOf(EventNotFoundException.class)
                    .hasMessageContaining(unknownId);
        }
    }

    @Nested
    @DisplayName("getEventsByOrderNumber()")
    class GetEventsByOrderNumberTests {

        @Test
        @DisplayName("Should return all events for a given order number")
        void shouldReturnEventsForOrder() {
            // Arrange
            OrderEvent created = buildOrderEvent(EventType.ORDER_CREATED);
            OrderEvent updated = buildOrderEvent(EventType.ORDER_UPDATED);
            created.setOrderNumber("ORD-100");
            updated.setOrderNumber("ORD-100");

            List<ConsumedEvent> entities = List.of(
                    buildConsumedEvent(created, ProcessingStatus.PROCESSED),
                    buildConsumedEvent(updated, ProcessingStatus.PROCESSED)
            );

            when(repository.findByOrderNumberOrderByConsumedAtAsc("ORD-100")).thenReturn(entities);

            // Act
            List<ConsumedEventResponse> result = service.getEventsByOrderNumber("ORD-100");

            // Assert
            assertThat(result).hasSize(2);
        }

        @Test
        @DisplayName("Should return empty list when no events found for order")
        void shouldReturnEmptyListWhenNoEvents() {
            // Arrange
            when(repository.findByOrderNumberOrderByConsumedAtAsc("UNKNOWN")).thenReturn(List.of());

            // Act
            List<ConsumedEventResponse> result = service.getEventsByOrderNumber("UNKNOWN");

            // Assert
            assertThat(result).isEmpty();
        }
    }

    @Nested
    @DisplayName("getSummary()")
    class GetSummaryTests {

        @Test
        @DisplayName("Should return correct aggregated statistics")
        void shouldReturnCorrectSummary() {
            // Arrange
            when(repository.count()).thenReturn(100L);
            when(repository.countByProcessingStatus(ProcessingStatus.PROCESSED)).thenReturn(90L);
            when(repository.countByProcessingStatus(ProcessingStatus.SKIPPED_DUPLICATE)).thenReturn(8L);
            when(repository.countByProcessingStatus(ProcessingStatus.FAILED)).thenReturn(2L);
            when(repository.findDistinctEventTypes()).thenReturn(List.of(EventType.ORDER_CREATED, EventType.ORDER_UPDATED));
            when(repository.countByEventType(EventType.ORDER_CREATED)).thenReturn(50L);
            when(repository.countByEventType(EventType.ORDER_UPDATED)).thenReturn(40L);
            when(repository.findDistinctTopicNames()).thenReturn(List.of("order-events", "order.created"));
            when(repository.countByTopicName("order-events")).thenReturn(90L);
            when(repository.countByTopicName("order.created")).thenReturn(10L);
            when(repository.findLatestConsumedAt()).thenReturn(Optional.of(LocalDateTime.now()));
            when(repository.findLatestProcessedAt()).thenReturn(Optional.of(LocalDateTime.now()));

            // Act
            EventSummaryResponse summary = service.getSummary();

            // Assert
            assertThat(summary.getTotalEventsReceived()).isEqualTo(100L);
            assertThat(summary.getProcessedCount()).isEqualTo(90L);
            assertThat(summary.getSkippedDuplicateCount()).isEqualTo(8L);
            assertThat(summary.getFailedCount()).isEqualTo(2L);
            assertThat(summary.getSuccessRatePercent()).isEqualTo(90.0);
            assertThat(summary.getEventsByType()).containsKey("ORDER_CREATED");
            assertThat(summary.getEventsByType()).containsKey("ORDER_UPDATED");
            assertThat(summary.getEventsByTopic()).containsKey("order-events");
            assertThat(summary.getLastEventConsumedAt()).isNotNull();
        }

        @Test
        @DisplayName("Should return 0% success rate when no events exist")
        void shouldReturnZeroSuccessRateWhenNoEvents() {
            // Arrange
            when(repository.count()).thenReturn(0L);
            when(repository.countByProcessingStatus(any())).thenReturn(0L);
            when(repository.findDistinctEventTypes()).thenReturn(List.of());
            when(repository.findDistinctTopicNames()).thenReturn(List.of());
            when(repository.findLatestConsumedAt()).thenReturn(Optional.empty());
            when(repository.findLatestProcessedAt()).thenReturn(Optional.empty());

            // Act
            EventSummaryResponse summary = service.getSummary();

            // Assert
            assertThat(summary.getTotalEventsReceived()).isEqualTo(0L);
            assertThat(summary.getSuccessRatePercent()).isEqualTo(0.0);
            assertThat(summary.getLastEventConsumedAt()).isNull();
        }
    }

    @Nested
    @DisplayName("toResponse() mapping")
    class ToResponseTests {

        @Test
        @DisplayName("Should map all entity fields to response DTO correctly")
        void shouldMapAllFields() {
            // Arrange
            OrderEvent event = buildOrderEvent(EventType.ORDER_SHIPPED);
            ConsumedEvent entity = buildConsumedEvent(event, ProcessingStatus.PROCESSED);
            entity.setId(5L);
            entity.setProcessingError(null);

            // Act
            ConsumedEventResponse response = service.toResponse(entity);

            // Assert — all fields mapped
            assertThat(response.getId()).isEqualTo(5L);
            assertThat(response.getEventId()).isEqualTo(entity.getEventId());
            assertThat(response.getEventType()).isEqualTo(EventType.ORDER_SHIPPED);
            assertThat(response.getOrderNumber()).isEqualTo(entity.getOrderNumber());
            assertThat(response.getTopicName()).isEqualTo(entity.getTopicName());
            assertThat(response.getPartitionId()).isEqualTo(entity.getPartitionId());
            assertThat(response.getKafkaOffset()).isEqualTo(entity.getKafkaOffset());
            assertThat(response.getProcessingStatus()).isEqualTo(ProcessingStatus.PROCESSED);
        }
    }
}
