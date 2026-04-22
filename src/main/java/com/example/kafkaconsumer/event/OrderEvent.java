package com.example.kafkaconsumer.event;

import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;

/**
 * Kafka Event Payload — the message body received from Apache Kafka topics.
 *
 * <p>This class is the <b>consumer-side mirror</b> of the {@code OrderEvent} published by
 * the {@code springboot-kafka-producer} service. It represents the canonical event
 * structure for Order lifecycle events in an event-driven architecture.
 *
 * <p><b>Why this class exists on the consumer side?</b>
 * <ul>
 *   <li>In a <em>monorepo</em> setup, you would share this class via a common module</li>
 *   <li>In a <em>polyrepo</em> setup (this demo), each service defines its own copy
 *       — this avoids tight coupling between producer and consumer codebases</li>
 *   <li>Using {@code @JsonIgnoreProperties(ignoreUnknown = true)} makes this class
 *       forward-compatible: new fields added by the producer are gracefully ignored</li>
 * </ul>
 *
 * <p><b>Key Fields for Consumer Logic:</b>
 * <ul>
 *   <li><b>eventId</b>: UUID — used for <em>idempotency checking</em> (skip duplicates)</li>
 *   <li><b>eventType</b>: Routes event to the correct handler/workflow</li>
 *   <li><b>orderNumber</b>: Kafka message KEY — all events for the same order arrive in order</li>
 *   <li><b>correlationId</b>: Links this event to the originating HTTP request for tracing</li>
 *   <li><b>version</b>: Enables schema evolution — handle v1 vs v2 events differently</li>
 * </ul>
 *
 * <p><b>Industry Note:</b> This is a "fat event" — it carries the full order data so
 * consumers can act without making synchronous calls back to the producer service.
 * This decoupling improves resilience: consumers work even when the producer is down.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderEvent {

    /**
     * Globally unique identifier for this specific event instance.
     *
     * <p><b>Consumer MUST use this for idempotent processing:</b> Before processing
     * an event, check if this eventId has already been processed. If yes, skip it.
     * This prevents duplicate side effects when Kafka retries delivery.
     */
    private String eventId;

    /**
     * Describes what happened in this event.
     * Used to route the event to the correct business logic handler.
     */
    private EventType eventType;

    /**
     * The business identifier of the order.
     *
     * <p>Used as the Kafka message KEY by the producer — this guarantees
     * that all events for the same order are delivered to the SAME Kafka partition,
     * preserving strict chronological ordering for each order's lifecycle.
     */
    private String orderNumber;

    private String customerId;

    private String customerEmail;

    /** The order status AFTER this event occurred. */
    private OrderStatus orderStatus;

    private String productName;

    private Integer quantity;

    private BigDecimal totalAmount;

    /**
     * Human-readable reason for the status change.
     * Particularly useful for ORDER_CANCELLED events — consumers can use this
     * to craft meaningful messages to customers.
     */
    private String statusReason;

    /**
     * Distributed tracing identifier.
     * Links this Kafka event back to the originating HTTP request or business
     * transaction. Pass this to downstream services to build a complete trace.
     */
    private String correlationId;

    /**
     * The microservice that published this event.
     * In multi-producer environments, use this to prevent event loops
     * (e.g., do not process your own events) and to route events correctly.
     */
    private String source;

    /**
     * Schema version — enables backward-compatible event evolution.
     * Consumers should handle both v1 and v2 events during rolling deployments.
     */
    private String version;

    /**
     * When this event was created by the producer (not when it was consumed).
     * Used for: event lag monitoring, audit trails, and event ordering validation.
     */
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime eventTimestamp;

    /**
     * Extensible metadata bag for passing additional context.
     * Examples: user agent, IP, feature flags, A/B test group.
     */
    private Map<String, Object> metadata;
}
