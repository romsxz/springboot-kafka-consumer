package com.example.kafkaconsumer.enums;

/**
 * Defines the types of domain events consumed from Apache Kafka.
 *
 * <p>These event types mirror the producer's event catalog and represent
 * every meaningful state transition in the Order lifecycle. A Kafka Consumer
 * can use this enum to route events to the correct business logic handler
 * without deserializing the full payload.
 *
 * <p><b>Industry Best Practice:</b> Use the {@code DOMAIN_ACTION} naming convention
 * (e.g., {@code ORDER_CREATED}). This makes event contracts explicit and enables
 * schema registry-based validation in production environments.
 *
 * <p><b>Consumer Routing Pattern:</b>
 * <pre>
 *   switch (event.getEventType()) {
 *     case ORDER_CREATED   → trigger inventory reservation
 *     case ORDER_CONFIRMED → trigger payment processing
 *     case ORDER_SHIPPED   → trigger customer notification
 *     case ORDER_DELIVERED → trigger loyalty points
 *     case ORDER_CANCELLED → trigger refund workflow
 *   }
 * </pre>
 */
public enum EventType {

    /**
     * Published when a new order is placed by a customer.
     * Consumer action: reserve inventory, send confirmation email.
     */
    ORDER_CREATED,

    /**
     * Published when an existing order's status changes.
     * Consumer action: update downstream records, notify relevant services.
     */
    ORDER_UPDATED,

    /**
     * Published when an order is confirmed (payment verified, inventory reserved).
     * Consumer action: trigger warehouse pick-list generation.
     */
    ORDER_CONFIRMED,

    /**
     * Published when an order is shipped to the customer.
     * Consumer action: send tracking notification, update shipping service.
     */
    ORDER_SHIPPED,

    /**
     * Published when an order is successfully delivered.
     * Consumer action: award loyalty points, request review, update analytics.
     */
    ORDER_DELIVERED,

    /**
     * Published when an order is cancelled by customer or system.
     * Consumer action: release inventory, trigger refund, send cancellation email.
     */
    ORDER_CANCELLED
}
