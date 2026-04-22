package com.example.kafkaconsumer.controller;

import com.example.kafkaconsumer.dto.ApiResponse;
import com.example.kafkaconsumer.dto.ConsumedEventResponse;
import com.example.kafkaconsumer.dto.EventSummaryResponse;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.example.kafkaconsumer.service.EventProcessingService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * REST API for querying consumed Kafka events stored in the database.
 *
 * <p>This controller exposes the consumer's internal state: all events received from
 * Kafka, their processing outcomes, and aggregated statistics. It enables operators
 * and developers to:
 *
 * <ul>
 *   <li>Verify that events published by the producer were actually consumed</li>
 *   <li>Inspect the processing outcome (PROCESSED, SKIPPED_DUPLICATE, FAILED)</li>
 *   <li>Debug failed events by examining the stored error messages</li>
 *   <li>Reconstruct the full event history for any specific order</li>
 *   <li>Monitor consumer health via summary statistics</li>
 * </ul>
 *
 * <p><b>Base URL:</b> {@code /api/v1/events}
 * <br><b>Swagger UI:</b> <a href="http://localhost:8081/swagger-ui.html">http://localhost:8081/swagger-ui.html</a>
 */
@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Consumed Events", description = "Query Kafka events consumed and processed by this service")
public class OrderEventController {

    private final EventProcessingService eventProcessingService;

    // ============================================================
    // SUMMARY ENDPOINT
    // ============================================================

    /**
     * Returns aggregated statistics across all consumed events.
     *
     * <p>Use this endpoint to get a quick health overview:
     * total events consumed, success rate, breakdown by type and topic,
     * and timestamps of the most recently processed event.
     */
    @Operation(
            summary = "Get processing summary",
            description = """
                    Returns aggregated statistics of all consumed Kafka events.
                    
                    Includes:
                    - Total events received from Kafka
                    - Count by ProcessingStatus (PROCESSED, SKIPPED_DUPLICATE, FAILED)
                    - Count by EventType (ORDER_CREATED, ORDER_UPDATED, etc.)
                    - Count by Kafka topic
                    - Processing success rate percentage
                    - Timestamps of last consumed and last processed event
                    """
    )
    @ApiResponses({
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Summary retrieved successfully")
    })
    @GetMapping("/summary")
    public ResponseEntity<ApiResponse<EventSummaryResponse>> getSummary() {
        log.debug("GET /api/v1/events/summary");
        EventSummaryResponse summary = eventProcessingService.getSummary();
        return ResponseEntity.ok(ApiResponse.success("Event processing summary retrieved successfully", summary));
    }

    // ============================================================
    // LIST ALL EVENTS
    // ============================================================

    /**
     * Returns all consumed events stored in the database.
     *
     * <p>Each record includes the full event payload, Kafka metadata
     * (topic, partition, offset), and processing status.
     * In production, this would be paginated.
     */
    @Operation(
            summary = "Get all consumed events",
            description = """
                    Returns all Kafka events consumed by this service, stored in the H2 database.
                    
                    Each record includes:
                    - The original event payload (order data)
                    - Kafka metadata: topic, partition, offset
                    - Processing outcome: PROCESSED, SKIPPED_DUPLICATE, or FAILED
                    - Timestamps: when consumed and when processed
                    """
    )
    @GetMapping
    public ResponseEntity<ApiResponse<List<ConsumedEventResponse>>> getAllEvents() {
        log.debug("GET /api/v1/events");
        List<ConsumedEventResponse> events = eventProcessingService.getAllEvents();
        return ResponseEntity.ok(ApiResponse.success(
                String.format("Retrieved %d consumed events", events.size()), events));
    }

    // ============================================================
    // GET BY ID
    // ============================================================

    /**
     * Returns a specific consumed event by its database ID.
     */
    @Operation(
            summary = "Get consumed event by database ID",
            description = "Returns the full details of a specific consumed event record by its internal database ID."
    )
    @ApiResponses({
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Event found"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Event not found",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class)))
    })
    @GetMapping("/{id}")
    public ResponseEntity<ApiResponse<ConsumedEventResponse>> getEventById(
            @Parameter(description = "Database record ID", example = "1")
            @PathVariable Long id) {
        log.debug("GET /api/v1/events/{}", id);
        ConsumedEventResponse event = eventProcessingService.getEventById(id);
        return ResponseEntity.ok(ApiResponse.success("Event retrieved successfully", event));
    }

    /**
     * Returns a consumed event by its Kafka event UUID (the eventId from the producer).
     *
     * <p>Use this to look up exactly how a specific event (identified by its producer-assigned UUID)
     * was handled by this consumer: was it processed, identified as a duplicate, or did it fail?
     */
    @Operation(
            summary = "Get consumed event by Kafka eventId",
            description = """
                    Returns a consumed event record by its Kafka eventId (the UUID assigned by the producer).
                    
                    This is the idempotency key — use this to verify:
                    - Was this specific event received?
                    - Was it PROCESSED, marked as SKIPPED_DUPLICATE, or FAILED?
                    - What Kafka topic/partition/offset it came from
                    """
    )
    @ApiResponses({
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Event found"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Event not found")
    })
    @GetMapping("/event-id/{eventId}")
    public ResponseEntity<ApiResponse<ConsumedEventResponse>> getEventByEventId(
            @Parameter(description = "The UUID event ID from the producer", example = "550e8400-e29b-41d4-a716-446655440000")
            @PathVariable String eventId) {
        log.debug("GET /api/v1/events/event-id/{}", eventId);
        ConsumedEventResponse event = eventProcessingService.getEventByEventId(eventId);
        return ResponseEntity.ok(ApiResponse.success("Event retrieved successfully", event));
    }

    // ============================================================
    // FILTER BY ORDER NUMBER
    // ============================================================

    /**
     * Returns all consumed events for a specific order.
     *
     * <p>This reconstructs the full event history for an order by returning all
     * events with the matching orderNumber, in chronological order. This shows
     * the complete lifecycle: ORDER_CREATED → ORDER_CONFIRMED → ORDER_SHIPPED → ORDER_DELIVERED
     */
    @Operation(
            summary = "Get all events for an order",
            description = """
                    Returns all consumed events for a specific order number, ordered chronologically.
                    
                    This reconstructs the complete event history for an order:
                    ORDER_CREATED → ORDER_CONFIRMED → ORDER_SHIPPED → ORDER_DELIVERED (or ORDER_CANCELLED)
                    
                    Use this to trace an order's full lifecycle through the system.
                    """
    )
    @GetMapping("/order/{orderNumber}")
    public ResponseEntity<ApiResponse<List<ConsumedEventResponse>>> getEventsByOrderNumber(
            @Parameter(description = "The order number", example = "ORD-20240115-001")
            @PathVariable String orderNumber) {
        log.debug("GET /api/v1/events/order/{}", orderNumber);
        List<ConsumedEventResponse> events = eventProcessingService.getEventsByOrderNumber(orderNumber);
        return ResponseEntity.ok(ApiResponse.success(
                String.format("Retrieved %d events for order %s", events.size(), orderNumber), events));
    }

    // ============================================================
    // FILTER BY EVENT TYPE
    // ============================================================

    /**
     * Returns all consumed events of a specific type.
     */
    @Operation(
            summary = "Get events by type",
            description = """
                    Returns all consumed events of a specific EventType.
                    
                    Valid values: ORDER_CREATED, ORDER_UPDATED, ORDER_CONFIRMED, ORDER_SHIPPED, ORDER_DELIVERED, ORDER_CANCELLED
                    """
    )
    @GetMapping("/type/{eventType}")
    public ResponseEntity<ApiResponse<List<ConsumedEventResponse>>> getEventsByType(
            @Parameter(description = "Event type", example = "ORDER_CREATED")
            @PathVariable EventType eventType) {
        log.debug("GET /api/v1/events/type/{}", eventType);
        List<ConsumedEventResponse> events = eventProcessingService.getEventsByType(eventType);
        return ResponseEntity.ok(ApiResponse.success(
                String.format("Retrieved %d events of type %s", events.size(), eventType), events));
    }

    // ============================================================
    // FILTER BY PROCESSING STATUS
    // ============================================================

    /**
     * Returns all consumed events with a specific processing status.
     *
     * <p>Key use cases:
     * <ul>
     *   <li>{@code FAILED} — find all events that need investigation or manual replay</li>
     *   <li>{@code SKIPPED_DUPLICATE} — audit how many duplicates were filtered out</li>
     *   <li>{@code PROCESSED} — verify normal processing is happening</li>
     * </ul>
     */
    @Operation(
            summary = "Get events by processing status",
            description = """
                    Returns all consumed events with the given processing outcome.
                    
                    Valid values:
                    - PROCESSED: Successfully processed events
                    - SKIPPED_DUPLICATE: Events skipped due to idempotency check (duplicate eventId)
                    - FAILED: Events that failed after all retry attempts (sent to DLT)
                    
                    Use FAILED to find all problematic messages requiring attention.
                    """
    )
    @GetMapping("/status/{processingStatus}")
    public ResponseEntity<ApiResponse<List<ConsumedEventResponse>>> getEventsByStatus(
            @Parameter(description = "Processing status", example = "PROCESSED")
            @PathVariable ProcessingStatus processingStatus) {
        log.debug("GET /api/v1/events/status/{}", processingStatus);
        List<ConsumedEventResponse> events = eventProcessingService.getEventsByProcessingStatus(processingStatus);
        return ResponseEntity.ok(ApiResponse.success(
                String.format("Retrieved %d events with status %s", events.size(), processingStatus), events));
    }

    // ============================================================
    // FILTER BY TOPIC
    // ============================================================

    /**
     * Returns all events consumed from a specific Kafka topic.
     *
     * <p>Use this to see which topics are contributing the most events,
     * or to verify consumption from a specific topic is working correctly.
     */
    @Operation(
            summary = "Get events by Kafka topic",
            description = """
                    Returns all events consumed from a specific Kafka topic.
                    
                    Common topics:
                    - order-events (aggregated — all event types)
                    - order.created (ORDER_CREATED events only)
                    - order.updated (ORDER_UPDATED events only)
                    - order.cancelled (ORDER_CANCELLED events only)
                    """
    )
    @GetMapping("/topic/{topicName}")
    public ResponseEntity<ApiResponse<List<ConsumedEventResponse>>> getEventsByTopic(
            @Parameter(description = "Kafka topic name", example = "order-events")
            @PathVariable String topicName) {
        log.debug("GET /api/v1/events/topic/{}", topicName);
        List<ConsumedEventResponse> events = eventProcessingService.getEventsByTopic(topicName);
        return ResponseEntity.ok(ApiResponse.success(
                String.format("Retrieved %d events from topic '%s'", events.size(), topicName), events));
    }
}
