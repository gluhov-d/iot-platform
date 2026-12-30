package com.github.gluhov.iotplatform.eventservice.adapter.in.http;

import com.github.gluhov.iotplatform.eventservice.adapter.out.kafka.KafkaEventPublisher;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.ConstraintViolationException;
import org.springframework.dao.DataAccessException;
import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

@RestControllerAdvice
class EventProblems {
    private final Tracer tracer;
    private final ObjectMapper mapper;

    EventProblems(Tracer tracer, ObjectMapper mapper) {
        this.tracer = tracer;
        this.mapper = mapper;
    }

    private Map<String, Object> problem(HttpStatus status, String code) {
        var span = tracer.currentSpan();
        String trace = span == null ? UUID.randomUUID().toString().replace("-", "") : span.context().traceId();
        return Map.of("status", status.value(), "title", status.getReasonPhrase(), "code", code,
                "type", "urn:iot-platform:problem:" + code, "traceId", trace);
    }

    void security(HttpServletResponse response, HttpStatus status) throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        if (status == HttpStatus.UNAUTHORIZED) response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        mapper.writeValue(response.getOutputStream(), problem(status, status.name()));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, Object>> handle(Exception error) {
        HttpStatus status = switch (error) {
            case KafkaEventPublisher.PublishException ignored -> HttpStatus.SERVICE_UNAVAILABLE;
            case DataAccessException ignored -> HttpStatus.SERVICE_UNAVAILABLE;
            case ConstraintViolationException ignored -> HttpStatus.BAD_REQUEST;
            case HttpMessageNotReadableException ignored -> HttpStatus.BAD_REQUEST;
            case MethodArgumentTypeMismatchException ignored -> HttpStatus.BAD_REQUEST;
            case ErrorResponse response -> HttpStatus.valueOf(response.getStatusCode().value());
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
        String code = switch (status) {
            case NOT_FOUND -> "EVENT_NOT_FOUND";
            case CONFLICT -> "EVENT_ID_AMBIGUOUS";
            case SERVICE_UNAVAILABLE -> error instanceof KafkaEventPublisher.PublishException failure
                    ? (failure.unknownOutcome() ? "KAFKA_PUBLISH_UNKNOWN" : "KAFKA_PUBLISH_FAILED") : "EVENT_STORE_UNAVAILABLE";
            case FORBIDDEN, UNAUTHORIZED -> status.name();
            default -> status.is4xxClientError() ? "VALIDATION_FAILED" : "INTERNAL_ERROR";
        };
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem(status, code));
    }
}
