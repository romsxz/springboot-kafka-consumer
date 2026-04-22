package com.example.kafkaconsumer.controller;

import com.example.kafkaconsumer.dto.ConsumedEventResponse;
import com.example.kafkaconsumer.dto.EventSummaryResponse;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.example.kafkaconsumer.exception.EventNotFoundException;
import com.example.kafkaconsumer.exception.GlobalExceptionHandler;
import com.example.kafkaconsumer.service.EventProcessingService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Web layer tests for {@link OrderEventController}.
 *
 * <p>Uses {@code @WebMvcTest} to load only the web layer (controller + exception handler),
 * with the {@link EventProcessingService} mocked via {@code @MockBean}.
 * This approach:
 * <ul>
 *   <li>Starts up fast (no full Spring context, no Kafka, no database)</li>
 *   <li>Tests HTTP request/response behavior in isolation</li>
 *   <li>Verifies routing, status codes, response structure, and error handling</li>
 * </ul>
 */
@WebMvcTest(OrderEventController.class)
@Import(GlobalExceptionHandler.class)
@DisplayName("OrderEventController Web Layer Tests")
class OrderEventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private EventProcessingService eventProcessingService;

    // ---- TEST FIXTURE ----

    private ConsumedEventResponse buildResponse(Long id, EventType type, ProcessingStatus status) {
        return ConsumedEventResponse.builder()
                .id(id)
                .eventId(UUID.randomUUID().toString())
                .eventType(type)
                .orderNumber("ORD-TEST-001")
                .customerId("CUST-001")
                .customerEmail("customer@example.com")
                .orderStatus(OrderStatus.PENDING)
                .productName("Test Product")
                .quantity(1)
                .totalAmount(new BigDecimal("199.99"))
                .correlationId(UUID.randomUUID().toString())
                .source("order-service")
                .version("1.0")
                .topicName("order-events")
                .partitionId(0)
                .kafkaOffset(10L)
                .processingStatus(status)
                .consumedAt(LocalDateTime.now())
                .processedAt(LocalDateTime.now())
                .build();
    }

    private EventSummaryResponse buildSummary() {
        return EventSummaryResponse.builder()
                .totalEventsReceived(100L)
                .processedCount(90L)
                .skippedDuplicateCount(8L)
                .failedCount(2L)
                .successRatePercent(90.0)
                .eventsByType(Map.of("ORDER_CREATED", 50L, "ORDER_UPDATED", 40L))
                .eventsByTopic(Map.of("order-events", 90L))
                .eventsByProcessingStatus(Map.of("PROCESSED", 90L, "FAILED", 2L))
                .lastEventConsumedAt(LocalDateTime.now())
                .build();
    }

    // ============================================================
    // GET SUMMARY
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/summary")
    class GetSummaryTests {

        @Test
        @DisplayName("Should return 200 with summary statistics")
        void shouldReturnSummary() throws Exception {
            when(eventProcessingService.getSummary()).thenReturn(buildSummary());

            mockMvc.perform(get("/api/v1/events/summary")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.totalEventsReceived").value(100))
                    .andExpect(jsonPath("$.data.processedCount").value(90))
                    .andExpect(jsonPath("$.data.failedCount").value(2))
                    .andExpect(jsonPath("$.data.successRatePercent").value(90.0));
        }
    }

    // ============================================================
    // GET ALL EVENTS
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events")
    class GetAllEventsTests {

        @Test
        @DisplayName("Should return 200 with list of all events")
        void shouldReturnAllEvents() throws Exception {
            List<ConsumedEventResponse> events = List.of(
                    buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED),
                    buildResponse(2L, EventType.ORDER_UPDATED, ProcessingStatus.PROCESSED)
            );
            when(eventProcessingService.getAllEvents()).thenReturn(events);

            mockMvc.perform(get("/api/v1/events")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data").isArray())
                    .andExpect(jsonPath("$.data.length()").value(2))
                    .andExpect(jsonPath("$.data[0].id").value(1))
                    .andExpect(jsonPath("$.data[1].id").value(2));
        }

        @Test
        @DisplayName("Should return 200 with empty list when no events exist")
        void shouldReturnEmptyListWhenNoEvents() throws Exception {
            when(eventProcessingService.getAllEvents()).thenReturn(List.of());

            mockMvc.perform(get("/api/v1/events")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data").isArray())
                    .andExpect(jsonPath("$.data.length()").value(0));
        }
    }

    // ============================================================
    // GET BY DB ID
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/{id}")
    class GetEventByIdTests {

        @Test
        @DisplayName("Should return 200 with event when found")
        void shouldReturnEventWhenFound() throws Exception {
            ConsumedEventResponse response = buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED);
            when(eventProcessingService.getEventById(1L)).thenReturn(response);

            mockMvc.perform(get("/api/v1/events/1")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.id").value(1))
                    .andExpect(jsonPath("$.data.processingStatus").value("PROCESSED"));
        }

        @Test
        @DisplayName("Should return 404 when event not found by ID")
        void shouldReturn404WhenNotFound() throws Exception {
            when(eventProcessingService.getEventById(999L))
                    .thenThrow(new EventNotFoundException(999L));

            mockMvc.perform(get("/api/v1/events/999")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.success").value(false))
                    .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("999")));
        }

        @Test
        @DisplayName("Should return 400 when ID is not a number")
        void shouldReturn400ForInvalidIdType() throws Exception {
            mockMvc.perform(get("/api/v1/events/not-a-number")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isBadRequest());
        }
    }

    // ============================================================
    // GET BY KAFKA EVENT ID
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/event-id/{eventId}")
    class GetEventByEventIdTests {

        @Test
        @DisplayName("Should return 200 when event found by eventId")
        void shouldReturnEventByEventId() throws Exception {
            String eventId = UUID.randomUUID().toString();
            ConsumedEventResponse response = buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED);
            response.setEventId(eventId);
            when(eventProcessingService.getEventByEventId(eventId)).thenReturn(response);

            mockMvc.perform(get("/api/v1/events/event-id/" + eventId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.eventId").value(eventId));
        }

        @Test
        @DisplayName("Should return 404 when eventId not found")
        void shouldReturn404WhenEventIdNotFound() throws Exception {
            String unknownId = UUID.randomUUID().toString();
            when(eventProcessingService.getEventByEventId(unknownId))
                    .thenThrow(new EventNotFoundException("eventId", unknownId));

            mockMvc.perform(get("/api/v1/events/event-id/" + unknownId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.success").value(false));
        }
    }

    // ============================================================
    // GET BY ORDER NUMBER
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/order/{orderNumber}")
    class GetEventsByOrderNumberTests {

        @Test
        @DisplayName("Should return all events for an order")
        void shouldReturnEventsForOrder() throws Exception {
            List<ConsumedEventResponse> events = List.of(
                    buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED),
                    buildResponse(2L, EventType.ORDER_UPDATED, ProcessingStatus.PROCESSED)
            );
            when(eventProcessingService.getEventsByOrderNumber("ORD-TEST-001")).thenReturn(events);

            mockMvc.perform(get("/api/v1/events/order/ORD-TEST-001")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.length()").value(2));
        }
    }

    // ============================================================
    // GET BY EVENT TYPE
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/type/{eventType}")
    class GetEventsByTypeTests {

        @Test
        @DisplayName("Should return events filtered by ORDER_CREATED type")
        void shouldReturnEventsByType() throws Exception {
            List<ConsumedEventResponse> events = List.of(
                    buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED)
            );
            when(eventProcessingService.getEventsByType(EventType.ORDER_CREATED)).thenReturn(events);

            mockMvc.perform(get("/api/v1/events/type/ORDER_CREATED")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.length()").value(1))
                    .andExpect(jsonPath("$.data[0].eventType").value("ORDER_CREATED"));
        }

        @Test
        @DisplayName("Should return 400 for invalid event type")
        void shouldReturn400ForInvalidEventType() throws Exception {
            mockMvc.perform(get("/api/v1/events/type/INVALID_TYPE")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isBadRequest());
        }
    }

    // ============================================================
    // GET BY PROCESSING STATUS
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/status/{processingStatus}")
    class GetEventsByStatusTests {

        @Test
        @DisplayName("Should return FAILED events for debugging")
        void shouldReturnFailedEvents() throws Exception {
            ConsumedEventResponse failedEvent = buildResponse(5L, EventType.ORDER_CREATED, ProcessingStatus.FAILED);
            failedEvent.setProcessingError("Database constraint violation");
            when(eventProcessingService.getEventsByProcessingStatus(ProcessingStatus.FAILED))
                    .thenReturn(List.of(failedEvent));

            mockMvc.perform(get("/api/v1/events/status/FAILED")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data[0].processingStatus").value("FAILED"))
                    .andExpect(jsonPath("$.data[0].processingError").value("Database constraint violation"));
        }

        @Test
        @DisplayName("Should return SKIPPED_DUPLICATE events for audit")
        void shouldReturnSkippedDuplicateEvents() throws Exception {
            when(eventProcessingService.getEventsByProcessingStatus(ProcessingStatus.SKIPPED_DUPLICATE))
                    .thenReturn(List.of(
                            buildResponse(3L, EventType.ORDER_CREATED, ProcessingStatus.SKIPPED_DUPLICATE)
                    ));

            mockMvc.perform(get("/api/v1/events/status/SKIPPED_DUPLICATE")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data[0].processingStatus").value("SKIPPED_DUPLICATE"));
        }
    }

    // ============================================================
    // GET BY TOPIC
    // ============================================================

    @Nested
    @DisplayName("GET /api/v1/events/topic/{topicName}")
    class GetEventsByTopicTests {

        @Test
        @DisplayName("Should return events from a specific Kafka topic")
        void shouldReturnEventsByTopic() throws Exception {
            when(eventProcessingService.getEventsByTopic("order-events"))
                    .thenReturn(List.of(
                            buildResponse(1L, EventType.ORDER_CREATED, ProcessingStatus.PROCESSED),
                            buildResponse(2L, EventType.ORDER_UPDATED, ProcessingStatus.PROCESSED)
                    ));

            mockMvc.perform(get("/api/v1/events/topic/order-events")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.length()").value(2));
        }
    }
}
