package com.example.kafkaconsumer.repository;

import com.example.kafkaconsumer.entity.ConsumedEvent;
import com.example.kafkaconsumer.enums.EventType;
import com.example.kafkaconsumer.enums.ProcessingStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

/**
 * Spring Data JPA repository for persisting and querying consumed Kafka events.
 *
 * <p>This repository is central to the <em>Idempotent Consumer Pattern</em>:
 * the {@code existsByEventId} method is the primary idempotency check — called
 * before processing any incoming Kafka message to detect and skip duplicates.
 *
 * <p><b>Why persist consumed events?</b>
 * <ul>
 *   <li><b>Idempotency:</b> Uniqueness on {@code eventId} prevents double-processing</li>
 *   <li><b>Audit Trail:</b> Full history of every message received and its outcome</li>
 *   <li><b>Debugging:</b> Query failed events with their error messages</li>
 *   <li><b>Replay:</b> Identify what was processed to safely replay missed events</li>
 *   <li><b>Metrics:</b> Count events by type/status for dashboards and SLA reports</li>
 * </ul>
 */
@Repository
public interface ConsumedEventRepository extends JpaRepository<ConsumedEvent, Long> {

    // ---- IDEMPOTENCY CHECK ----

    /**
     * Checks whether an event with the given eventId has already been processed.
     *
     * <p>This is the <b>core idempotency check</b>. Call this BEFORE any business
     * logic to ensure the same event is never processed twice, even if Kafka
     * retries delivery or the consumer restarts and replays offsets.
     *
     * @param eventId the UUID from the producer's OrderEvent
     * @return true if already processed (skip this event), false if new (process it)
     */
    boolean existsByEventId(String eventId);

    /**
     * Retrieves the first record for a specific eventId.
     * The first record is always the PROCESSED one; subsequent records are SKIPPED_DUPLICATE.
     */
    Optional<ConsumedEvent> findFirstByEventId(String eventId);

    // ---- QUERY BY ORDER ----

    /**
     * Returns all events for a given order, ordered chronologically.
     * This reconstructs the full event history for a specific order.
     */
    List<ConsumedEvent> findByOrderNumberOrderByConsumedAtAsc(String orderNumber);

    // ---- QUERY BY EVENT TYPE ----

    /**
     * Returns all events of a specific type (e.g., all ORDER_CREATED events).
     */
    List<ConsumedEvent> findByEventTypeOrderByConsumedAtDesc(EventType eventType);

    // ---- QUERY BY PROCESSING STATUS ----

    /**
     * Returns all events with the given processing outcome.
     * Use ProcessingStatus.FAILED to find all events that need investigation.
     */
    List<ConsumedEvent> findByProcessingStatusOrderByConsumedAtDesc(ProcessingStatus processingStatus);

    // ---- QUERY BY TOPIC ----

    /**
     * Returns all events consumed from a specific Kafka topic.
     */
    List<ConsumedEvent> findByTopicNameOrderByConsumedAtDesc(String topicName);

    // ---- AGGREGATE QUERIES ----

    /**
     * Counts events by processing status (for the summary dashboard).
     */
    long countByProcessingStatus(ProcessingStatus processingStatus);

    /**
     * Counts events by event type (for topic distribution analytics).
     */
    long countByEventType(EventType eventType);

    /**
     * Counts events consumed from a specific topic.
     */
    long countByTopicName(String topicName);

    /**
     * Returns the timestamp of the most recently consumed event.
     */
    @Query("SELECT MAX(e.consumedAt) FROM ConsumedEvent e")
    Optional<LocalDateTime> findLatestConsumedAt();

    /**
     * Returns the timestamp of the most recently processed event.
     */
    @Query("SELECT MAX(e.processedAt) FROM ConsumedEvent e WHERE e.processingStatus = 'PROCESSED'")
    Optional<LocalDateTime> findLatestProcessedAt();

    /**
     * Returns all distinct event types present in the database.
     */
    @Query("SELECT DISTINCT e.eventType FROM ConsumedEvent e")
    List<EventType> findDistinctEventTypes();

    /**
     * Returns all distinct topic names present in the database.
     */
    @Query("SELECT DISTINCT e.topicName FROM ConsumedEvent e")
    List<String> findDistinctTopicNames();
}
