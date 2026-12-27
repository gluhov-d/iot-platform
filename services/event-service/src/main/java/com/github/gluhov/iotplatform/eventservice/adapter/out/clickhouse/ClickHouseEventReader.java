package com.github.gluhov.iotplatform.eventservice.adapter.out.clickhouse;

import com.github.gluhov.iotplatform.eventservice.api.model.Event;
import com.github.gluhov.iotplatform.eventservice.api.model.EventPage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.*;

import static org.springframework.http.HttpStatus.*;

@Component
public class ClickHouseEventReader {
    private static final String SELECT = """
            SELECT event_id, device_id, timestamp_ms, event_type, source_system, payload
            FROM iot_platform.device_events FINAL
            """;
    private static final Base64.Encoder ENCODE = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder DECODE = Base64.getUrlDecoder();
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final SecretKeySpec key;
    private final int defaultLimit;
    private final int maxExecutionTimeSeconds;
    private final long maxRowsToRead;
    private final long maxBytesToRead;

    public ClickHouseEventReader(JdbcTemplate jdbc, ObjectMapper mapper, @Value("${events.cursor-key}") String secret,
                                 @Value("${events.default-limit}") int defaultLimit,
                                 @Value("${events.clickhouse.max-execution-time-seconds}") int maxExecutionTimeSeconds,
                                 @Value("${events.clickhouse.max-rows-to-read}") long maxRowsToRead,
                                 @Value("${events.clickhouse.max-bytes-to-read}") long maxBytesToRead) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.key = new SecretKeySpec(Base64.getDecoder().decode(secret), "HmacSHA256");
        if (key.getEncoded().length < 32 || defaultLimit < 1 || defaultLimit > 100
                || maxExecutionTimeSeconds < 1 || maxRowsToRead < 1 || maxBytesToRead < 1) {
            throw new IllegalArgumentException("Неверные настройки чтения событий");
        }
        this.defaultLimit = defaultLimit;
        this.maxExecutionTimeSeconds = maxExecutionTimeSeconds;
        this.maxRowsToRead = maxRowsToRead;
        this.maxBytesToRead = maxBytesToRead;
    }

    public Event get(String eventId) {
        var events = jdbc.query(SELECT + " WHERE event_id = ? LIMIT 2" + settings(), this::event, eventId);
        if (events.isEmpty()) throw new ResponseStatusException(NOT_FOUND);
        if (events.size() > 1) throw new ResponseStatusException(CONFLICT);
        return events.getFirst();
    }

    public EventPage list(String deviceId, OffsetDateTime from, OffsetDateTime to, Integer limit, String cursor) {
        int size = limit == null ? defaultLimit : limit;
        Duration window = Duration.between(from, to);
        if (size < 1 || size > 100 || window.isNegative() || window.isZero() || window.compareTo(Duration.ofDays(31)) > 0) {
            throw new ResponseStatusException(BAD_REQUEST);
        }
        var start = from.toInstant();
        var end = to.toInstant();
        String sql = SELECT + """
                WHERE device_id = ? AND event_date BETWEEN toDate(?) AND toDate(?)
                  AND timestamp_ms >= ? AND timestamp_ms < ?
                """;
        var args = new ArrayList<Object>(List.of(deviceId, date(start), date(end.minusNanos(1)), ceilMillis(start), ceilMillis(end)));
        if (cursor != null) {
            Position last = decode(cursor, deviceId, start, end);
            sql += " AND (timestamp_ms, event_id) < (?, ?)";
            args.add(last.timestamp());
            args.add(last.id());
        }
        args.add(size + 1);
        var rows = jdbc.query(sql + " ORDER BY timestamp_ms DESC, event_id DESC LIMIT ?" + settings(), this::event, args.toArray());
        if (rows.size() <= size) return new EventPage(rows);
        var last = rows.get(size - 1);
        String data = ENCODE.encodeToString(mapper.writeValueAsBytes(new Position(last.getTimestampMs(), last.getEventId())));
        return new EventPage(rows.subList(0, size)).nextCursor("v1." + data + "." + ENCODE.encodeToString(sign(data, deviceId, start, end)));
    }

    private String settings() {
        return " SETTINGS max_execution_time = " + maxExecutionTimeSeconds
                + ", max_rows_to_read = " + maxRowsToRead
                + ", max_bytes_to_read = " + maxBytesToRead
                + ", read_overflow_mode = 'throw', timeout_overflow_mode = 'throw'";
    }

    private Event event(ResultSet row, int index) throws SQLException {
        String payload = row.getString("payload");
        return new Event(row.getString("event_id"), row.getString("device_id"), row.getLong("timestamp_ms"), row.getString("event_type"))
                .sourceSystem(row.getString("source_system"))
                .payload(parsePayload(payload));
    }

    /** Сохранённая Avro-строка не обязана быть JSON-объектом: для API payload=null, сырое значение остаётся в ClickHouse. */
    private Map<String, Object> parsePayload(String payload) {
        if (payload == null || payload.isBlank()) return null;
        try {
            return mapper.readValue(payload, new TypeReference<Map<String, Object>>() {});
        } catch (tools.jackson.core.JacksonException error) {
            return null;
        }
    }

    private record Position(long timestamp, String id) {}

    private Position decode(String cursor, String device, Instant start, Instant end) {
        String[] parts = cursor.split("\\.", -1);
        if (parts.length != 3 || !parts[0].equals("v1")) throw new ResponseStatusException(BAD_REQUEST);
        byte[] expected = ENCODE.encode(sign(parts[1], device, start, end));
        if (!MessageDigest.isEqual(expected, parts[2].getBytes(StandardCharsets.US_ASCII))) throw new ResponseStatusException(BAD_REQUEST);
        return mapper.readValue(DECODE.decode(parts[1]), Position.class);
    }

    private byte[] sign(String data, String device, Instant start, Instant end) {
        try {
            var mac = Mac.getInstance(key.getAlgorithm());
            mac.init(key);
            return mac.doFinal(mapper.writeValueAsBytes(List.of("v1", device, start.toString(), end.toString(), data)));
        } catch (GeneralSecurityException error) {
            throw new IllegalStateException("Не удалось подписать курсор", error);
        }
    }

    private static String date(Instant value) { return value.atOffset(ZoneOffset.UTC).toLocalDate().toString(); }

    private static long ceilMillis(Instant instant) {
        try {
            return Math.addExact(instant.toEpochMilli(), instant.getNano() % 1_000_000 == 0 ? 0 : 1);
        } catch (ArithmeticException error) {
            throw new ResponseStatusException(BAD_REQUEST);
        }
    }
}
