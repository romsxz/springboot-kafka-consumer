package com.example.kafkaconsumer.consumer;

import com.example.kafkaconsumer.event.OrderEvent;
import com.example.kafkaconsumer.service.EventProcessingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Kafka Event Consumer — listens to Apache Kafka topics and processes Order lifecycle events.
 *
 * <p>This is the <b>entry point</b> for all incoming Kafka messages. It acts as the
 * bridge between the Kafka infrastructure and the business logic in
 * {@link EventProcessingService}.
 *
 * <p><b>What this class demonstrates:</b>
 * <ol>
 *   <li><b>{@code @KafkaListener}</b> — subscribes to Kafka topics and receives messages
 *       as typed Java objects (deserialized by the JsonDeserializer configured in
 *       {@link com.example.kafkaconsumer.config.KafkaConsumerConfig})</li>
 *   <li><b>Manual Acknowledgment</b> — the {@link Acknowledgment} parameter allows the
 *       consumer to commit the Kafka offset ONLY after successful processing, ensuring
 *       <em>at-least-once delivery</em> semantics</li>
 *   <li><b>Header Extraction</b> — Kafka metadata (topic, partition, offset) is injected
 *       via {@code @Header} annotations for logging, tracing, and storage</li>
 *   <li><b>Concurrent Consumption</b> — the container factory runs 3 threads, each
 *       independently processing messages from their assigned partitions</li>
 *   <li><b>Error Handling</b> — unhandled exceptions bubble up to the
 *       {@link org.springframework.kafka.listener.DefaultErrorHandler}, which applies
 *       exponential backoff retries and routes to DLT on failure</li>
 * </ol>
 *
 * <p><b>Message Flow:</b>
 * <pre>
 *   Kafka Broker (order-events topic)
 *          │
 *          ▼
 *   KafkaListenerContainerFactory
 *   (ConcurrentMessageListenerContainer, 3 threads)
 *          │
 *          ▼
 *   OrderEventConsumer.consumeAllOrderEvents()
 *          │
 *          ├── EventProcessingService.processEvent()
 *          │           │
 *          │           ├── Idempotency check (existsByEventId)
 *          │           ├── Save to DB (ConsumedEvent)
 *          │           └── Return result
 *          │
 *          └── ack.acknowledge()  ← Commit offset to Kafka
 * </pre>
 *
 * <p><b>Why subscribe to both aggregated AND specific topics?</b>
 * <ul>
 *   <li>{@code order-events} = the aggregated topic, receives ALL event types</li>
 *   <li>{@code order.created}, {@code order.updated}, {@code order.cancelled} =
 *       specific-event topics for selective subscriptions</li>
 *   <li>This consumer subscribes to all of them to demonstrate multi-topic consumption.
 *       The {@link EventProcessingService} handles duplicate detection via eventId.</li>
 * </ul>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final EventProcessingService eventProcessingService;

    // ============================================================
    // PRIMARY LISTENER — Aggregated Topic (ALL event types)
    // ============================================================

    /**
     * Consumes all Order events from the aggregated {@code order-events} topic.
     *
     * <p>This is the <b>main consumer</b> that handles the full Order lifecycle.
     * It subscribes to the aggregated topic where the producer publishes ALL event types
     * (created, updated, cancelled, etc.) in one stream.
     *
     * <p><b>Parameter Explanation:</b>
     * <ul>
     *   <li>{@code @Payload OrderEvent event} — the deserialized message body</li>
     *   <li>{@code @Header(KafkaHeaders.RECEIVED_TOPIC)} — which topic this message came from</li>
     *   <li>{@code @Header(KafkaHeaders.RECEIVED_PARTITION)} — which partition (0, 1, or 2)</li>
     *   <li>{@code @Header(KafkaHeaders.OFFSET)} — the message's position in the partition log</li>
     *   <li>{@code Acknowledgment} — used to manually commit the offset after processing</li>
     * </ul>
     *
     * <p><b>Manual Acknowledgment Flow:</b>
     * <pre>
     *   1. Receive message from Kafka (offset NOT yet committed)
     *   2. Process message (business logic)
     *   3. If success → ack.acknowledge() → Kafka commits the offset
     *   4. If exception → do NOT ack → DefaultErrorHandler retries → DLT on max retries
     * </pre>
     *
     * @param event       the deserialized {@link OrderEvent} from Kafka
     * @param topic       the Kafka topic name (injected from message header)
     * @param partition   the Kafka partition ID (injected from message header)
     * @param offset      the Kafka message offset (injected from message header)
     * @param acknowledgment manual acknowledgment handle
     */
    @KafkaListener(
            topics = "${app.kafka.topics.order-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeAllOrderEvents(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info(">>> Received event from [{}] partition={} offset={}: type={}, order={}, correlationId={}",
                topic, partition, offset,
                event.getEventType(), event.getOrderNumber(), event.getCorrelationId());

        try {
            eventProcessingService.processEvent(event, topic, partition, offset);

            // CRITICAL: Commit the offset ONLY after successful processing.
            // If we crash before this line, Kafka will re-deliver this message
            // on the next consumer startup — ensuring at-least-once delivery.
            acknowledgment.acknowledge();

            log.info("<<< Event acknowledged: type={}, order={}, offset={}",
                    event.getEventType(), event.getOrderNumber(), offset);

        } catch (Exception ex) {
            log.error("!!! Failed to process event: type={}, order={}, offset={}, error={}",
                    event.getEventType(), event.getOrderNumber(), offset, ex.getMessage(), ex);
            // DO NOT acknowledge — this re-delivers the message.
            // The DefaultErrorHandler in KafkaConsumerConfig will apply
            // exponential backoff retries and eventually route to the DLT.
            throw ex;
        }
    }

    // ============================================================
    // SPECIFIC TOPIC LISTENERS — Selective Subscriptions
    // Uses a DIFFERENT consumer group to independently consume
    // the same events from specific-purpose topics.
    // ============================================================

    /**
     * Consumes ORDER_CREATED events from the dedicated {@code order.created} topic.
     *
     * <p>This demonstrates how a microservice can subscribe to only the specific
     * event types it cares about. For example:
     * <ul>
     *   <li>An <em>inventory service</em> only needs ORDER_CREATED to reserve stock</li>
     *   <li>A <em>billing service</em> only needs ORDER_CREATED and ORDER_CANCELLED</li>
     *   <li>A <em>shipping service</em> only needs ORDER_CONFIRMED events</li>
     * </ul>
     *
     * <p>This listener uses a dedicated consumer group ({@code order-created-consumer-group})
     * so it independently tracks its own offset position in the {@code order.created} topic,
     * separate from the main aggregated topic consumer.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.order-created}",
            groupId = "order-created-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderCreatedEvents(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info(">>> [order.created topic] ORDER_CREATED: order={}, customer={}, amount={}",
                event.getOrderNumber(), event.getCustomerId(), event.getTotalAmount());

        try {
            eventProcessingService.processEvent(event, topic, partition, offset);
            acknowledgment.acknowledge();
            log.info("<<< [order.created topic] Acknowledged: order={}, offset={}",
                    event.getOrderNumber(), offset);
        } catch (Exception ex) {
            log.error("!!! [order.created topic] Failed: order={}, error={}", event.getOrderNumber(), ex.getMessage(), ex);
            throw ex;
        }
    }

    /**
     * Consumes ORDER_UPDATED events from the dedicated {@code order.updated} topic.
     *
     * <p>Examples of services that would use this:
     * <ul>
     *   <li><em>Notification service</em>: send SMS when order is SHIPPED</li>
     *   <li><em>Analytics service</em>: track order status distribution over time</li>
     *   <li><em>CRM service</em>: update customer order history</li>
     * </ul>
     */
    @KafkaListener(
            topics = "${app.kafka.topics.order-updated}",
            groupId = "order-updated-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderUpdatedEvents(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info(">>> [order.updated topic] ORDER_UPDATED: order={}, newStatus={}",
                event.getOrderNumber(), event.getOrderStatus());

        try {
            eventProcessingService.processEvent(event, topic, partition, offset);
            acknowledgment.acknowledge();
            log.info("<<< [order.updated topic] Acknowledged: order={}, status={}, offset={}",
                    event.getOrderNumber(), event.getOrderStatus(), offset);
        } catch (Exception ex) {
            log.error("!!! [order.updated topic] Failed: order={}, error={}", event.getOrderNumber(), ex.getMessage(), ex);
            throw ex;
        }
    }

    /**
     * Consumes ORDER_CANCELLED events from the dedicated {@code order.cancelled} topic.
     *
     * <p>Examples of services that would use this:
     * <ul>
     *   <li><em>Payment service</em>: initiate refund processing</li>
     *   <li><em>Inventory service</em>: release reserved stock</li>
     *   <li><em>Notification service</em>: send cancellation confirmation email</li>
     * </ul>
     */
    @KafkaListener(
            topics = "${app.kafka.topics.order-cancelled}",
            groupId = "order-cancelled-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderCancelledEvents(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info(">>> [order.cancelled topic] ORDER_CANCELLED: order={}, reason={}",
                event.getOrderNumber(), event.getStatusReason());

        try {
            eventProcessingService.processEvent(event, topic, partition, offset);
            acknowledgment.acknowledge();
            log.info("<<< [order.cancelled topic] Acknowledged: order={}, offset={}",
                    event.getOrderNumber(), offset);
        } catch (Exception ex) {
            log.error("!!! [order.cancelled topic] Failed: order={}, error={}", event.getOrderNumber(), ex.getMessage(), ex);
            throw ex;
        }
    }
}
