package com.example.kafkaconsumer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * Aggregated statistics summary of all consumed Kafka events.
 *
 * <p>This summary provides a high-level health and throughput overview of
 * the consumer service. It answers key operational questions:
 * <ul>
 *   <li>How many events have been consumed in total?</li>
 *   <li>What percentage are being processed successfully vs. failing?</li>
 *   <li>How many duplicate events are being filtered out?</li>
 *   <li>Which event types are most frequent?</li>
 *   <li>Which Kafka topics are most active?</li>
 * </ul>
 *
 * <p><b>Industry Use:</b> This data feeds into dashboards (Grafana, Datadog),
 * SLA reports, and capacity planning. In production, this would typically
 * be exposed via a Prometheus metrics endpoint alongside this REST endpoint.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Schema(description = "Aggregated statistics of all consumed Kafka events")
public class EventSummaryResponse {

    @Schema(description = "Total number of Kafka messages received (across all topics)", example = "1250")
    private long totalEventsReceived;

    @Schema(description = "Successfully processed events", example = "1200")
    private long processedCount;

    @Schema(description = "Events skipped due to duplicate detection (idempotency)", example = "45")
    private long skippedDuplicateCount;

    @Schema(description = "Events that failed processing and went to DLT", example = "5")
    private long failedCount;

    @Schema(description = "Processing success rate as a percentage", example = "96.00")
    private double successRatePercent;

    @Schema(description = "Event counts broken down by EventType", example = "{\"ORDER_CREATED\": 400, \"ORDER_UPDATED\": 600}")
    private Map<String, Long> eventsByType;

    @Schema(description = "Event counts broken down by Kafka topic", example = "{\"order-events\": 1000, \"order.created\": 250}")
    private Map<String, Long> eventsByTopic;

    @Schema(description = "Event counts broken down by ProcessingStatus")
    private Map<String, Long> eventsByProcessingStatus;

    @Schema(description = "Timestamp of the most recently consumed event")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime lastEventConsumedAt;

    @Schema(description = "Timestamp of the most recently processed event")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime lastEventProcessedAt;

    @Schema(description = "When this summary was generated")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    @Builder.Default
    private LocalDateTime generatedAt = LocalDateTime.now();
}
