package com.example.kafkaconsumer.enums;

/**
 * Represents the processing outcome of a consumed Kafka event.
 *
 * <p>Every event received by this consumer service is persisted to the database
 * with one of these statuses. This provides a complete audit trail of all
 * consumed messages and enables:
 * <ul>
 *   <li><b>Observability:</b> Query how many events were processed, skipped, or failed</li>
 *   <li><b>Debugging:</b> Inspect failed events with their error messages</li>
 *   <li><b>Idempotency Proof:</b> See which events were detected as duplicates</li>
 *   <li><b>SLA Monitoring:</b> Track processing success rate over time</li>
 * </ul>
 *
 * <p><b>Industry Note:</b> Tracking message processing state in the database
 * is an essential pattern for building reliable event-driven systems.
 * It complements the Kafka consumer group offset mechanism with application-level
 * idempotency and detailed failure diagnostics.
 */
public enum ProcessingStatus {

    /**
     * The event was successfully received and processed by the consumer.
     * All business logic executed without errors.
     */
    PROCESSED,

    /**
     * The event was received but skipped because an event with the same
     * {@code eventId} was already processed (idempotency enforcement).
     *
     * <p>This can happen when:
     * <ul>
     *   <li>The same event appears on multiple topics (aggregated + specific)</li>
     *   <li>Kafka retries deliver a message that was already committed</li>
     *   <li>A consumer restarts and replays already-processed offsets</li>
     * </ul>
     */
    SKIPPED_DUPLICATE,

    /**
     * The event processing failed after all retry attempts were exhausted.
     * The event has been sent to the Dead Letter Topic (DLT) for manual inspection.
     *
     * <p>Common causes:
     * <ul>
     *   <li>Malformed payload that could not be deserialized</li>
     *   <li>Database constraint violations</li>
     *   <li>Downstream service timeouts or unavailability</li>
     * </ul>
     */
    FAILED
}
