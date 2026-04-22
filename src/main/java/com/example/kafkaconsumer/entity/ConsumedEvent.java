package com.example.kafkaconsumer.entity;

import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.OrderStatus;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * JPA Entity that persists every Kafka event consumed by this service.
 *
 * <p>This entity serves multiple critical purposes in a production system:
 *
 * <p><b>1. Idempotency Store:</b> The {@code eventId} column (UNIQUE constraint)
 * acts as the idempotency key. Before processing any event, the service checks
 * if this eventId already exists. If it does, the event is skipped — preventing
 * duplicate side effects even if Kafka delivers the same message more than once.
 *
 * <p><b>2. Audit Trail:</b> Every consumed event is stored permanently with its
 * full payload, Kafka metadata (topic, partition, offset), and processing outcome.
 * This enables forensic analysis, compliance reporting, and debugging.
 *
 * <p><b>3. Observability:</b> The {@code processingStatus} column enables real-time
 * monitoring of consumer health: how many events were processed, skipped (duplicates),
 * or failed.
 *
 * <p><b>4. Dead Letter Tracking:</b> Events that fail processing ({@code FAILED} status)
 * are stored here with their error message, giving operators a queryable view of
 * all problematic messages alongside the DLT (Dead Letter Topic) in Kafka.
 *
 * <p><b>Industry Note:</b> Persisting consumed events to a database implements
 * the <em>Idempotent Consumer Pattern</em> — a fundamental building block of
 * reliable event-driven architectures.
 */
@Entity
@Table(
    name = "consumed_events",
    indexes = {
        @Index(name = "idx_event_id",      columnList = "eventId"),
        @Index(name = "idx_order_number",  columnList = "orderNumber"),
        @Index(name = "idx_event_type",    columnList = "eventType"),
        @Index(name = "idx_proc_status",   columnList = "processingStatus"),
        @Index(name = "idx_topic_name",    columnList = "topicName"),
        @Index(name = "idx_consumed_at",   columnList = "consumedAt")
    }
)
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumedEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // ---- EVENT IDENTIFICATION (idempotency key) ----

    /**
     * The UUID from the producer's {@code OrderEvent.eventId}.
     *
     * <p>Idempotency is enforced at the application layer via {@code existsByEventId()}
     * before processing. This allows multiple records per eventId:
     * the first will be PROCESSED, subsequent ones will be SKIPPED_DUPLICATE.
     * This design enables a complete audit trail of every delivery attempt.
     */
    @Column(nullable = false, length = 36)
    private String eventId;

    /**
     * The type of domain event (ORDER_CREATED, ORDER_UPDATED, etc.).
     * Stored as string for readability in the database.
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private EventType eventType;

    // ---- ORDER DOMAIN DATA (from the event payload) ----

    @Column(nullable = false, length = 50)
    private String orderNumber;

    @Column(length = 50)
    private String customerId;

    @Column(length = 100)
    private String customerEmail;

    @Enumerated(EnumType.STRING)
    @Column(length = 20)
    private OrderStatus orderStatus;

    @Column(length = 200)
    private String productName;

    private Integer quantity;

    @Column(precision = 10, scale = 2)
    private BigDecimal totalAmount;

    @Column(length = 500)
    private String statusReason;

    @Column(length = 36)
    private String correlationId;

    /** The service that published this event (e.g., "order-service"). */
    @Column(length = 50)
    private String source;

    /** Event schema version for forward-compatibility. */
    @Column(length = 10)
    private String version;

    /** Timestamp of when the event was CREATED by the producer. */
    @Column
    private LocalDateTime eventTimestamp;

    // ---- KAFKA METADATA (where this message came from) ----

    /**
     * The Kafka topic this event was consumed from.
     * Helps distinguish messages received from different topic subscriptions.
     */
    @Column(nullable = false, length = 100)
    private String topicName;

    /** The Kafka partition number this message was stored in. */
    @Column(nullable = false)
    private Integer partitionId;

    /**
     * The Kafka offset of this message within its partition.
     * Together with topicName + partitionId, this uniquely identifies
     * the exact position of this message in Kafka's log.
     */
    @Column(nullable = false)
    private Long kafkaOffset;

    // ---- PROCESSING STATE (consumer-side tracking) ----

    /**
     * The outcome of processing this event.
     * PROCESSED, SKIPPED_DUPLICATE, or FAILED.
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private ProcessingStatus processingStatus;

    /**
     * Error message if processing failed.
     * Populated when processingStatus = FAILED.
     * Used to diagnose why a message ended up in the DLT.
     */
    @Column(length = 2000)
    private String processingError;

    /** Timestamp when this event was received from Kafka. */
    @Column(nullable = false, updatable = false)
    private LocalDateTime consumedAt;

    /** Timestamp when processing was completed (null if still processing). */
    @Column
    private LocalDateTime processedAt;

    @PrePersist
    protected void onCreate() {
        consumedAt = LocalDateTime.now();
    }
}
