package com.example.kafkaconsumer.exception;

/**
 * Thrown when a consumed event record cannot be found in the database.
 *
 * <p>This is a {@link RuntimeException} so that Spring's transaction management
 * will automatically roll back any active transaction if this is thrown during
 * a transactional operation.
 */
public class EventNotFoundException extends RuntimeException {

    public EventNotFoundException(String message) {
        super(message);
    }

    public EventNotFoundException(Long id) {
        super("Consumed event not found with id: " + id);
    }

    public EventNotFoundException(String field, String value) {
        super("Consumed event not found with " + field + ": " + value);
    }
}
