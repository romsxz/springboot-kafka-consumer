package com.example.kafkaconsumer.enums;

/**
 * Represents the lifecycle states of an Order as received from Kafka events.
 *
 * <p>The consumer reads the {@code orderStatus} field from the incoming
 * {@link com.example.kafkaconsumer.event.OrderEvent} to understand the current
 * state of the order and take appropriate action.
 *
 * <p><b>State Transition Flow:</b>
 * <pre>
 *   PENDING → CONFIRMED → PROCESSING → SHIPPED → DELIVERED
 *       ↘         ↘           ↘           ↘
 *                              CANCELLED
 * </pre>
 *
 * <p><b>Consumer Responsibilities by State:</b>
 * <ul>
 *   <li>{@code PENDING}    → Reserve stock, await payment confirmation</li>
 *   <li>{@code CONFIRMED}  → Generate pick list for warehouse</li>
 *   <li>{@code PROCESSING} → Assign to packing queue</li>
 *   <li>{@code SHIPPED}    → Send tracking email to customer</li>
 *   <li>{@code DELIVERED}  → Award loyalty points, request feedback</li>
 *   <li>{@code CANCELLED}  → Release reserved stock, process refund</li>
 * </ul>
 */
public enum OrderStatus {

    /** Order received but not yet confirmed (awaiting payment/validation). */
    PENDING,

    /** Payment confirmed and inventory reserved. */
    CONFIRMED,

    /** Order is being packed/prepared for shipment. */
    PROCESSING,

    /** Order has been handed to the shipping carrier. */
    SHIPPED,

    /** Order successfully delivered to customer. */
    DELIVERED,

    /** Order has been cancelled (by customer or system). */
    CANCELLED
}
