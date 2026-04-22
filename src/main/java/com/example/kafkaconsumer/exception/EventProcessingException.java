package com.example.kafkaconsumer.exception;

/**
 * Thrown when a Kafka event cannot be processed due to a business logic or
 * data integrity error.
 *
 * <p>When this exception propagates out of a {@code @KafkaListener} method,
 * the {@link org.springframework.kafka.listener.DefaultErrorHandler} intercepts it,
 * applies the configured backoff/retry policy, and ultimately routes the message
 * to the Dead Letter Topic (DLT) after all retries are exhausted.
 *
 * <p><b>Usage Guidelines:</b>
 * <ul>
 *   <li>Throw this for <em>non-retryable</em> business errors (invalid data, schema mismatch)</li>
 *   <li>For transient errors (DB timeouts, external service unavailability), simply let the
 *       original exception propagate so the retry mechanism handles it</li>
 *   <li>Mark non-retryable exception types in {@code KafkaConsumerConfig} via
 *       {@code errorHandler.addNotRetryableExceptions(...)}</li>
 * </ul>
 */
public class EventProcessingException extends RuntimeException {

    public EventProcessingException(String message) {
        super(message);
    }

    public EventProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
