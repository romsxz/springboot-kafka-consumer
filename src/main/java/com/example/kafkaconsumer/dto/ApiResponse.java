package com.example.kafkaconsumer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Standardized API response envelope for all REST endpoints.
 *
 * <p>Every API response from this service is wrapped in this envelope to provide
 * a consistent, predictable structure for API consumers. This follows industry
 * best practices for REST API design.
 *
 * <p><b>Benefits of a standard response envelope:</b>
 * <ul>
 *   <li>Clients always know where to find the data ({@code data} field)</li>
 *   <li>Error details are always in the same place ({@code errors} field)</li>
 *   <li>The {@code requestId} enables end-to-end tracing across microservices</li>
 *   <li>The {@code timestamp} helps with debugging and latency analysis</li>
 * </ul>
 *
 * @param <T> the type of the response payload
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
@Schema(description = "Standard API response wrapper for all endpoints")
public class ApiResponse<T> {

    /**
     * Indicates whether the request was processed successfully.
     * Clients should check this field before accessing {@code data}.
     */
    @Schema(description = "true if the request succeeded, false if it failed", example = "true")
    private boolean success;

    /**
     * Human-readable message describing the outcome.
     * On success: a brief description of what was done.
     * On failure: a summary of what went wrong.
     */
    @Schema(description = "Human-readable result message", example = "Events retrieved successfully")
    private String message;

    /**
     * The actual response payload.
     * Null on error responses.
     */
    @Schema(description = "Response payload (null on error)")
    private T data;

    /**
     * Server-side timestamp of when this response was generated.
     * Useful for debugging time-sensitive issues and measuring API latency.
     */
    @Schema(description = "Server timestamp when this response was generated")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    @Builder.Default
    private LocalDateTime timestamp = LocalDateTime.now();

    /**
     * Unique identifier for this specific request-response cycle.
     * Include this in bug reports or support tickets to enable log correlation.
     */
    @Schema(description = "Unique request ID for tracing and support", example = "a1b2c3d4-...")
    @Builder.Default
    private String requestId = UUID.randomUUID().toString();

    /**
     * List of validation or business rule errors (for 4xx responses).
     * Null on success responses.
     */
    @Schema(description = "List of error details (populated on failure)")
    private List<String> errors;

    // ---- Static factory helpers ----

    /** Creates a successful response with data payload. */
    public static <T> ApiResponse<T> success(String message, T data) {
        return ApiResponse.<T>builder()
                .success(true)
                .message(message)
                .data(data)
                .build();
    }

    /** Creates a successful response with no payload (e.g., DELETE). */
    public static <T> ApiResponse<T> success(String message) {
        return ApiResponse.<T>builder()
                .success(true)
                .message(message)
                .build();
    }

    /** Creates an error response with a message and optional error details. */
    public static <T> ApiResponse<T> error(String message, List<String> errors) {
        return ApiResponse.<T>builder()
                .success(false)
                .message(message)
                .errors(errors)
                .build();
    }

    /** Creates a simple error response from a single error message. */
    public static <T> ApiResponse<T> error(String message) {
        return ApiResponse.<T>builder()
                .success(false)
                .message(message)
                .build();
    }
}
