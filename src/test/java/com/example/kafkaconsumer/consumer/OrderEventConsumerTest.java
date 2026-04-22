package com.example.kafkaconsumer.consumer;

import com.example.kafkaconsumer.entity.ConsumedEvent;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.example.kafkaconsumer.event.OrderEvent;
import com.example.kafkaconsumer.service.EventProcessingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link OrderEventConsumer}.
 *
 * <p>These tests directly invoke the {@code @KafkaListener} methods to verify
 * that the consumer delegates correctly to {@link EventProcessingService} and
 * handles acknowledgment and error scenarios properly — without requiring
 * a running Kafka broker.
 *
 * <p><b>Key scenarios tested:</b>
 * <ul>
 *   <li>Successful event processing → acknowledgment called</li>
 *   <li>Processing exception → acknowledgment NOT called, exception re-thrown</li>
 *   <li>All four listener methods tested independently</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("OrderEventConsumer Unit Tests")
class OrderEventConsumerTest {

    @Mock
    private EventProcessingService eventProcessingService;

    @Mock
    private Acknowledgment acknowledgment;

    @InjectMocks
    private OrderEventConsumer consumer;

    private static final String TOPIC = "order-events";
    private static final int PARTITION = 0;
    private static final long OFFSET = 100L;

    private OrderEvent buildEvent(EventType eventType, OrderStatus status) {
        return OrderEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType(eventType)
                .orderNumber("ORD-UNIT-001")
                .customerId("CUST-001")
                .customerEmail("test@example.com")
                .orderStatus(status)
                .productName("Test Product")
                .quantity(1)
                .totalAmount(new BigDecimal("99.99"))
                .correlationId(UUID.randomUUID().toString())
                .source("order-service")
                .version("1.0")
                .eventTimestamp(LocalDateTime.now())
                .build();
    }

    private ConsumedEvent buildProcessedEntity(OrderEvent event) {
        return ConsumedEvent.builder()
                .id(1L)
                .eventId(event.getEventId())
                .eventType(event.getEventType())
                .orderNumber(event.getOrderNumber())
                .topicName(TOPIC)
                .partitionId(PARTITION)
                .kafkaOffset(OFFSET)
                .processingStatus(ProcessingStatus.PROCESSED)
                .processedAt(LocalDateTime.now())
                .build();
    }

    // ============================================================
    // MAIN LISTENER TESTS
    // ============================================================

    @Nested
    @DisplayName("consumeAllOrderEvents() — main aggregated topic listener")
    class ConsumeAllOrderEventsTests {

        @Test
        @DisplayName("Should process event and acknowledge on success")
        void shouldProcessAndAcknowledgeOnSuccess() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenReturn(buildProcessedEntity(event));

            // Act
            consumer.consumeAllOrderEvents(event, TOPIC, PARTITION, OFFSET, acknowledgment);

            // Assert
            verify(eventProcessingService).processEvent(event, TOPIC, PARTITION, OFFSET);
            verify(acknowledgment).acknowledge();
        }

        @Test
        @DisplayName("Should NOT acknowledge when processing throws exception")
        void shouldNotAcknowledgeOnException() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenThrow(new RuntimeException("Database failure"));

            // Act & Assert
            assertThatThrownBy(() ->
                    consumer.consumeAllOrderEvents(event, TOPIC, PARTITION, OFFSET, acknowledgment))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("Database failure");

            // Verification: ack must NOT be called — this forces Kafka to re-deliver
            verify(acknowledgment, never()).acknowledge();
        }

        @Test
        @DisplayName("Should pass all Kafka metadata to service")
        void shouldPassKafkaMetadataToService() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_UPDATED, OrderStatus.CONFIRMED);
            String topic = "order-events";
            int partition = 2;
            long offset = 777L;

            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenReturn(buildProcessedEntity(event));

            // Act
            consumer.consumeAllOrderEvents(event, topic, partition, offset, acknowledgment);

            // Assert — verify exact metadata is passed through
            verify(eventProcessingService).processEvent(event, topic, partition, offset);
        }
    }

    // ============================================================
    // ORDER CREATED LISTENER TESTS
    // ============================================================

    @Nested
    @DisplayName("consumeOrderCreatedEvents() — order.created topic listener")
    class ConsumeOrderCreatedTests {

        @Test
        @DisplayName("Should process ORDER_CREATED event and acknowledge")
        void shouldProcessAndAcknowledge() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);
            String createdTopic = "order.created";
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenReturn(buildProcessedEntity(event));

            // Act
            consumer.consumeOrderCreatedEvents(event, createdTopic, PARTITION, OFFSET, acknowledgment);

            // Assert
            verify(eventProcessingService).processEvent(event, createdTopic, PARTITION, OFFSET);
            verify(acknowledgment).acknowledge();
        }

        @Test
        @DisplayName("Should NOT acknowledge and rethrow on processing failure")
        void shouldRethrowOnFailure() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CREATED, OrderStatus.PENDING);
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenThrow(new RuntimeException("Service unavailable"));

            // Act & Assert
            assertThatThrownBy(() ->
                    consumer.consumeOrderCreatedEvents(event, "order.created", PARTITION, OFFSET, acknowledgment))
                    .isInstanceOf(RuntimeException.class);

            verify(acknowledgment, never()).acknowledge();
        }
    }

    // ============================================================
    // ORDER UPDATED LISTENER TESTS
    // ============================================================

    @Nested
    @DisplayName("consumeOrderUpdatedEvents() — order.updated topic listener")
    class ConsumeOrderUpdatedTests {

        @Test
        @DisplayName("Should process ORDER_UPDATED event and acknowledge")
        void shouldProcessAndAcknowledge() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_UPDATED, OrderStatus.SHIPPED);
            String updatedTopic = "order.updated";
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenReturn(buildProcessedEntity(event));

            // Act
            consumer.consumeOrderUpdatedEvents(event, updatedTopic, PARTITION, OFFSET, acknowledgment);

            // Assert
            verify(eventProcessingService).processEvent(event, updatedTopic, PARTITION, OFFSET);
            verify(acknowledgment).acknowledge();
        }

        @Test
        @DisplayName("Should NOT acknowledge on failure")
        void shouldNotAcknowledgeOnFailure() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_UPDATED, OrderStatus.SHIPPED);
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenThrow(new IllegalStateException("Invalid state"));

            // Act & Assert
            assertThatThrownBy(() ->
                    consumer.consumeOrderUpdatedEvents(event, "order.updated", PARTITION, OFFSET, acknowledgment))
                    .isInstanceOf(IllegalStateException.class);

            verify(acknowledgment, never()).acknowledge();
        }
    }

    // ============================================================
    // ORDER CANCELLED LISTENER TESTS
    // ============================================================

    @Nested
    @DisplayName("consumeOrderCancelledEvents() — order.cancelled topic listener")
    class ConsumeOrderCancelledTests {

        @Test
        @DisplayName("Should process ORDER_CANCELLED event and acknowledge")
        void shouldProcessAndAcknowledge() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CANCELLED, OrderStatus.CANCELLED);
            event.setStatusReason("Customer requested cancellation");
            String cancelledTopic = "order.cancelled";
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenReturn(buildProcessedEntity(event));

            // Act
            consumer.consumeOrderCancelledEvents(event, cancelledTopic, PARTITION, OFFSET, acknowledgment);

            // Assert
            verify(eventProcessingService).processEvent(event, cancelledTopic, PARTITION, OFFSET);
            verify(acknowledgment).acknowledge();
        }

        @Test
        @DisplayName("Should NOT acknowledge on failure")
        void shouldNotAcknowledgeOnFailure() {
            // Arrange
            OrderEvent event = buildEvent(EventType.ORDER_CANCELLED, OrderStatus.CANCELLED);
            when(eventProcessingService.processEvent(any(), any(), anyInt(), anyLong()))
                    .thenThrow(new RuntimeException("Failed to process cancellation"));

            // Act & Assert
            assertThatThrownBy(() ->
                    consumer.consumeOrderCancelledEvents(event, "order.cancelled", PARTITION, OFFSET, acknowledgment))
                    .isInstanceOf(RuntimeException.class);

            verify(acknowledgment, never()).acknowledge();
        }
    }
}
