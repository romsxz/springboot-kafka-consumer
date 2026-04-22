package com.example.kafkaconsumer.config;

import com.example.kafkaconsumer.event.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Consumer Configuration — the heart of the consumer service.
 *
 * <p>This configuration class wires together all the components needed for
 * industrial-strength Kafka message consumption:
 *
 * <ol>
 *   <li><b>ConsumerFactory</b> — creates consumer instances with the correct
 *       deserializer and connection settings</li>
 *   <li><b>ConcurrentKafkaListenerContainerFactory</b> — manages a thread pool of
 *       concurrent consumer threads (matching Kafka partition count)</li>
 *   <li><b>Manual Acknowledgment (MANUAL_IMMEDIATE)</b> — offsets are committed
 *       ONLY after successful processing, preventing message loss</li>
 *   <li><b>DefaultErrorHandler + ExponentialBackOff</b> — automatic retry with
 *       increasing delays before giving up</li>
 *   <li><b>DeadLetterPublishingRecoverer</b> — failed messages (after max retries)
 *       are published to a Dead Letter Topic (DLT) for inspection and manual replay</li>
 * </ol>
 *
 * <p><b>Key Design Decisions:</b>
 * <ul>
 *   <li>Concurrency = 3 (matches the 3-partition topic configuration from the producer)</li>
 *   <li>disable.auto.commit = true (we commit offsets manually after processing)</li>
 *   <li>auto.offset.reset = earliest (catch up on any missed messages on startup)</li>
 *   <li>Non-retryable exceptions (e.g., {@link IllegalArgumentException}) are sent
 *       directly to DLT without retrying — prevents poison pill messages from
 *       blocking the consumer</li>
 * </ul>
 */
@Configuration
@EnableKafka
@Slf4j
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Value("${app.kafka.consumer.max-retries:3}")
    private int maxRetries;

    @Value("${app.kafka.consumer.initial-backoff-ms:1000}")
    private long initialBackoffMs;

    @Value("${app.kafka.consumer.backoff-multiplier:2.0}")
    private double backoffMultiplier;

    @Value("${app.kafka.consumer.max-backoff-ms:10000}")
    private long maxBackoffMs;

    // ============================================================
    // CONSUMER FACTORY
    // Creates Kafka Consumer instances with all necessary settings
    // ============================================================

    /**
     * Creates the ConsumerFactory that produces configured {@code KafkaConsumer} instances.
     *
     * <p><b>JsonDeserializer Configuration:</b> Since the producer disabled type headers
     * ({@code spring.json.add.type.headers=false}), we explicitly tell the deserializer
     * to always deserialize the value as {@link OrderEvent}. This avoids the
     * {@code ClassNotFoundException} that would occur if type headers were required.
     */
    @Bean
    public ConsumerFactory<String, OrderEvent> consumerFactory() {
        Map<String, Object> props = new HashMap<>();

        // Connection
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // Deserializers
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        // CRITICAL: Disable auto-commit — we use MANUAL acknowledgment.
        // This means Kafka will NOT automatically advance the offset after poll().
        // The consumer manually calls ack.acknowledge() ONLY after successful processing.
        // This prevents message loss if the consumer crashes mid-processing.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Start from the beginning of the topic on first run (or after offset reset)
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // How many records to return per poll() call — tune based on processing speed
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        // Consumer group health check timings
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10000);

        // Max time between poll() calls — if exceeded, consumer is removed from group
        // Set high enough to account for slow message processing
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        // JsonDeserializer settings
        // Trust all packages — in production, restrict to specific packages
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        // Always deserialize value as OrderEvent (no type header required)
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        // Do not try to use type info headers (producer disabled them)
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(OrderEvent.class, false)
        );
    }

    // ============================================================
    // KAFKA LISTENER CONTAINER FACTORY
    // Manages the lifecycle of concurrent consumer threads
    // ============================================================

    /**
     * Creates the factory that builds and manages Kafka listener containers.
     *
     * <p><b>Concurrency:</b> 3 threads — one per Kafka partition (the producer creates
     * topics with 3 partitions). Each thread independently polls its assigned partitions,
     * enabling true parallel consumption.
     *
     * <p><b>Error Handling Pipeline:</b>
     * <pre>
     *   Message fails → DefaultErrorHandler intercepts →
     *     → Retry 1 (1s delay) → Retry 2 (2s delay) → Retry 3 (4s delay) →
     *     → Max retries exhausted → DeadLetterPublishingRecoverer →
     *     → Message published to order-events.DLT
     * </pre>
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);

        // Match the number of partitions in the Kafka topics
        // Each consumer thread handles one or more partitions
        factory.setConcurrency(3);

        // MANUAL_IMMEDIATE: Commit offset immediately when ack.acknowledge() is called
        // This is the safest mode for at-least-once delivery guarantee
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        // How long to wait for new messages in each poll() call
        factory.getContainerProperties().setPollTimeout(3000);

        // ---- ERROR HANDLER WITH EXPONENTIAL BACKOFF + DLQ ----
        ExponentialBackOff backOff = new ExponentialBackOff(initialBackoffMs, backoffMultiplier);
        backOff.setMaxElapsedTime(maxBackoffMs * maxRetries);

        // DeadLetterPublishingRecoverer: when all retries fail, publish the original
        // message to a Dead Letter Topic (DLT) named: {original-topic}.DLT
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // Non-retryable exceptions: send directly to DLT without retrying.
        // These are "poison pill" scenarios where retrying will never help.
        errorHandler.addNotRetryableExceptions(
                IllegalArgumentException.class,    // invalid/malformed data
                IllegalStateException.class        // unrecoverable state errors
        );

        // Log every retry attempt for observability
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Retry attempt {} for message at topic={}, partition={}, offset={}: {}",
                        deliveryAttempt,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        ex.getMessage())
        );

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    // ============================================================
    // PRODUCER FACTORY + KAFKA TEMPLATE
    // Used exclusively by DeadLetterPublishingRecoverer to write to DLT
    // ============================================================

    /**
     * Producer factory for the DLT (Dead Letter Topic) publisher.
     *
     * <p>A consumer service needing a producer is a common and valid pattern
     * when implementing DLQ/DLT handling. The consumer sends failed messages
     * to the DLT so they can be inspected, fixed, and replayed.
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * KafkaTemplate used by the DeadLetterPublishingRecoverer to send failed
     * messages to the Dead Letter Topic.
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
