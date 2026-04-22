package com.example.kafkaconsumer.dto;

import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Data Transfer Object for returning consumed event details via the REST API.
 *
 * <p>This DTO combines the original event payload fields (order domain data)
 * with Kafka metadata (topic, partition, offset) and consumer-side processing
 * state (processingStatus, processingError, consumedAt, processedAt).
 *
 * <p>Providing this combined view through the API gives operators and developers
 * full visibility into exactly what was consumed, where it came from in Kafka,
 * and how it was handled by this service.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Schema(description = "Complete record of a Kafka event consumed by this service")
public class ConsumedEventResponse {

    @Schema(description = "Internal database ID of the consumed event record", example = "1")
    private Long id;

    // ---- Event Identification ----

    @Schema(description = "Unique event ID from the producer (used for idempotency)", example = "550e8400-e29b-41d4-a716-446655440000")
    private String eventId;

    @Schema(description = "Type of the domain event", example = "ORDER_CREATED")
    private EventType eventType;

    // ---- Order Domain Data ----

    @Schema(description = "Business order number", example = "ORD-20240115-001")
    private String orderNumber;

    @Schema(description = "Customer identifier", example = "CUST-001")
    private String customerId;

    @Schema(description = "Customer email address", example = "customer@example.com")
    private String customerEmail;

    @Schema(description = "Order status at time of this event", example = "PENDING")
    private OrderStatus orderStatus;

    @Schema(description = "Product name in the order", example = "Laptop Pro X")
    private String productName;

    @Schema(description = "Quantity ordered", example = "2")
    private Integer quantity;

    @Schema(description = "Total order amount", example = "2499.98")
    private BigDecimal totalAmount;

    @Schema(description = "Reason for status change (especially for cancellations)", example = "Customer requested cancellation")
    private String statusReason;

    @Schema(description = "Distributed tracing correlation ID", example = "a1b2c3d4-...")
    private String correlationId;

    @Schema(description = "Source service that produced this event", example = "order-service")
    private String source;

    @Schema(description = "Event schema version", example = "1.0")
    private String version;

    @Schema(description = "When the event was created by the producer")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime eventTimestamp;

    // ---- Kafka Metadata ----

    @Schema(description = "Kafka topic this event was consumed from", example = "order-events")
    private String topicName;

    @Schema(description = "Kafka partition number", example = "0")
    private Integer partitionId;

    @Schema(description = "Kafka message offset within the partition", example = "42")
    private Long kafkaOffset;

    // ---- Processing State ----

    @Schema(description = "Processing outcome: PROCESSED, SKIPPED_DUPLICATE, or FAILED", example = "PROCESSED")
    private ProcessingStatus processingStatus;

    @Schema(description = "Error message if processing failed (null on success)", example = "null")
    private String processingError;

    @Schema(description = "When this event was received from Kafka")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime consumedAt;

    @Schema(description = "When processing was completed")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime processedAt;
}
