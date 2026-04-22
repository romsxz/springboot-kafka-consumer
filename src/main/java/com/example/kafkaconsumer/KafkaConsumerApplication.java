package com.example.kafkaconsumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot Kafka Consumer — Industry Standard Event Consumption Service.
 *
 * <h2>What is a Kafka Consumer?</h2>
 * <p>A Kafka Consumer is a service that <b>reads (consumes) messages</b> from Apache Kafka
 * topics and processes them. In an event-driven architecture, consumers are the services
 * that <em>react</em> to things that happen in the system.
 *
 * <h2>When to Use a Kafka Consumer?</h2>
 * <ul>
 *   <li><b>Decoupled Processing:</b> When you want to process events without the producer
 *       knowing who is consuming them (loose coupling)</li>
 *   <li><b>Async Workflows:</b> Email notifications, order fulfillment, inventory updates
 *       that don't need to block the original HTTP request</li>
 *   <li><b>Fan-Out:</b> Multiple independent services consuming the same events
 *       (each consumer group gets its own copy of every message)</li>
 *   <li><b>Event Replay:</b> Reprocess historical events from any point in time
 *       (Kafka retains messages for a configurable retention period)</li>
 *   <li><b>Microservice Communication:</b> Services communicating via events rather than
 *       synchronous REST calls — improves resilience and scalability</li>
 * </ul>
 *
 * <h2>Why This is Important to Applications</h2>
 * <ul>
 *   <li><b>Resilience:</b> If the consumer is down, events queue up in Kafka and are
 *       processed when the consumer restarts — no data loss</li>
 *   <li><b>Scalability:</b> Add more consumer instances to handle higher throughput;
 *       Kafka automatically rebalances partitions across instances</li>
 *   <li><b>Replayability:</b> Rewind consumer offsets to reprocess events after a bug fix</li>
 *   <li><b>Observability:</b> Kafka consumer lag monitoring shows real-time processing health</li>
 * </ul>
 *
 * <h2>Industry Best Practices Implemented</h2>
 * <ol>
 *   <li><b>Idempotent Consumer Pattern</b> — eventId deduplication prevents double-processing</li>
 *   <li><b>Manual Acknowledgment</b> — offset committed only after successful processing</li>
 *   <li><b>Dead Letter Topic (DLT)</b> — failed messages routed to {@code order-events.DLT}</li>
 *   <li><b>Exponential Backoff Retry</b> — transient failures retried with increasing delays</li>
 *   <li><b>Concurrent Consumers</b> — 3 parallel threads for partitioned throughput</li>
 *   <li><b>Full Audit Trail</b> — every consumed event persisted with Kafka metadata</li>
 * </ol>
 *
 * <h2>Quick Start</h2>
 * <pre>
 *   # 1. Start Kafka (Docker)
 *   docker run -d --name kafka -p 9092:9092 \
 *     -e KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181 \
 *     bitnami/kafka:latest
 *
 *   # 2. Start this consumer (port 8081)
 *   mvn spring-boot:run
 *
 *   # 3. Start the producer on port 8080 and publish events
 *   # 4. Watch this service consume them via Swagger UI:
 *   #    http://localhost:8081/swagger-ui.html
 * </pre>
 *
 * @see <a href="http://localhost:8081/swagger-ui.html">Swagger UI</a>
 * @see <a href="http://localhost:8081/actuator/health">Health Check</a>
 * @see <a href="http://localhost:8081/h2-console">H2 Database Console</a>
 */
@SpringBootApplication
public class KafkaConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaConsumerApplication.class, args);
    }
}
