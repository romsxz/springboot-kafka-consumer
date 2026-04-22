package com.example.kafkaconsumer.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * OpenAPI / Swagger UI configuration for the Kafka Consumer service.
 *
 * <p>Exposes a rich API documentation UI at {@code /swagger-ui.html} that allows
 * developers to explore and test all REST endpoints interactively.
 *
 * <p><b>Access URLs:</b>
 * <ul>
 *   <li>Swagger UI:  <a href="http://localhost:8081/swagger-ui.html">http://localhost:8081/swagger-ui.html</a></li>
 *   <li>OpenAPI JSON: <a href="http://localhost:8081/api-docs">http://localhost:8081/api-docs</a></li>
 * </ul>
 */
@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Spring Boot Kafka Consumer API")
                        .description("""
                                ## Apache Kafka Consumer — Industry Standard Event Consumption Service
                                
                                This service demonstrates best-practice patterns for consuming events from Apache Kafka:
                                
                                ### Key Features
                                - **Idempotent Consumer Pattern** — prevents duplicate event processing using eventId
                                - **Manual Acknowledgment** — offsets committed only after successful processing
                                - **Dead Letter Topic (DLT)** — failed messages routed to `order-events.DLT` after retries
                                - **Exponential Backoff** — intelligent retry strategy for transient failures
                                - **Full Audit Trail** — every consumed event persisted with processing metadata
                                - **Concurrent Consumers** — 3 parallel consumer threads for high throughput
                                
                                ### REST API
                                Query consumed events stored in the H2 database:
                                - Browse all events, filter by type/status/topic/order
                                - View processing statistics and health summary
                                - Inspect failed events for debugging
                                
                                ### Pair with Kafka Producer
                                Run the `springboot-kafka-producer` on **port 8080** to produce events
                                that this service will consume.
                                """)
                        .version("1.0.0")
                        .contact(new Contact()
                                .name("Kafka Consumer Demo")
                                .email("demo@example.com"))
                        .license(new License()
                                .name("MIT License")
                                .url("https://opensource.org/licenses/MIT")))
                .servers(List.of(
                        new Server()
                                .url("http://localhost:8081")
                                .description("Local Development Server")
                ));
    }
}
