package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import com.google.protobuf.ByteString;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.grpc.event.dcb.*;
import tools.jackson.databind.ObjectMapper;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/** Проверка ключа и занятости устройства относится к одному маркеру согласованности Axon. */
public final class AxonOperationStore {
    private final DcbEventChannel channel;
    private final ObjectMapper mapper;
    private final long timeoutMs;
    private final long retryNanos;

    public AxonOperationStore(DcbEventChannel channel, ObjectMapper mapper, Duration timeout, Duration retryDelay) {
        this.channel = channel;
        this.mapper = mapper;
        this.timeoutMs = timeout.toMillis();
        this.retryNanos = retryDelay.toNanos();
        if (timeoutMs <= 0 || retryNanos <= 0) throw new IllegalArgumentException("Ожидается положительная длительность");
    }

    public record Accepted(UUID operationId, String issuer, String subject, String keyHash, String requestHash,
                           String deviceId, String targetVersion, String traceparent, Instant deadline) {}
    public record Pending(long position, UUID operationId) {}
    private static final Tag QUEUE = tag("agent-queue", "accepted-updates-v1");
    private static final Tag REVIEW = tag("agent-review", "manual-v1");

    public int manualReviews() {
        var pending = new java.util.HashSet<UUID>();
        for (Event event : read(REVIEW).events()) {
            var state = mapper.readValue(event.getPayload().toByteArray(), State.class);
            if ("MANUAL_REVIEW".equals(state.status())) pending.add(state.accepted().operationId());
            else pending.remove(state.accepted().operationId());
        }
        return pending.size();
    }
    public static final class Conflict extends RuntimeException {
        public Conflict() { this("IDEMPOTENCY_CONFLICT"); }
        public Conflict(String code) { super(code); }
    }
    private record History(List<Event> events, long marker) {}

    public record State(Accepted accepted, Step step, boolean started, String routerId, String oldVersion,
                        String commandId, long timestampMs, String status, String reason) {}
    record Snapshot(State state, long marker) {}

    public State state(UUID operationId) { return snapshot(operationId).state(); }

    /** После внешней сверки оператор закрывает инцидент и освобождает устройство одной записью DCB. */
    public void resolveManually(UUID id, String device, String operator, String incident) {
        if (!operator.matches("[A-Za-z0-9._-]{1,64}") || !incident.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Нужны идентификаторы оператора и инцидента");
        }
        var before = snapshot(id);
        var state = before.state();
        if (!"MANUAL_REVIEW".equals(state.status()) || !state.accepted().deviceId().equals(device)) throw new Conflict();
        var resolved = new State(state.accepted(), state.step(), false, state.routerId(), state.oldVersion(),
                state.commandId(), state.timestampMs(), "RESOLVED_MANUALLY", state.reason());
        var tags = List.of(operation(id), tag("agent-device", device), REVIEW,
                tag("review-operator", operator), tag("review-incident", incident));
        if (!append(before.marker(), "ManualReviewResolved", resolved, List.of(operation(id)), tags)) throw new Conflict();
    }

    Snapshot snapshot(UUID operationId) {
        var history = read(operation(operationId));
        if (history.events().isEmpty()) throw new java.util.NoSuchElementException();
        var last = history.events().getLast();
        State state = last.getName().equals("UpdateAccepted")
                ? new State(decode(last), Step.SET, false, null, null, null, last.getTimestamp(), "ACCEPTED", null)
                : mapper.readValue(last.getPayload().toByteArray(), State.class);
        return new Snapshot(state, history.marker());
    }

    boolean record(Snapshot before, State after, String eventName, boolean release) {
        Tag operation = operation(before.state().accepted().operationId());
        var tags = new ArrayList<Tag>();
        tags.add(operation);
        if ("MANUAL_REVIEW".equals(after.status()) || "MANUAL_REVIEW".equals(before.state().status())) tags.add(REVIEW);
        if (release) tags.add(tag("agent-device", after.accepted().deviceId()));
        return append(before.marker(), release ? "DeviceReleased" : eventName, after, List.of(operation), tags);
    }

    public UUID accept(String issuer, String subject, String key, String deviceId, String targetVersion,
                       String traceparent, Instant deadline) {
        String keyHash = digest(issuer, subject, key);
        String requestHash = digest(deviceId, targetVersion);
        Tag scope = tag("agent-key", keyHash);
        Tag device = tag("agent-device", deviceId);
        var accepted = new Accepted(UUID.randomUUID(), issuer, subject, keyHash, requestHash,
                deviceId, targetVersion, traceparent, deadline);
        long end = System.nanoTime() + MILLISECONDS.toNanos(timeoutMs);
        var history = readUntil(end, scope, device);
        var prior = resolve(history, accepted);
        if (prior.isPresent()) return prior.get();
        if (appendUntil(end, history.marker(), "UpdateAccepted", accepted, List.of(scope, device),
                List.of(scope, device, operation(accepted.operationId()), QUEUE))) return accepted.operationId();
        // Конфликт может прийти до видимости победившей записи. Повторяем только чтение.
        while (true) {
            if (end - System.nanoTime() <= 0) throw new IllegalStateException("Результат конкурирующей записи Axon не виден");
            var winner = resolve(readUntil(end, scope, device), accepted);
            if (winner.isPresent()) return winner.get();
            long remaining = end - System.nanoTime();
            if (remaining <= 0) throw new IllegalStateException("Результат конкурирующей записи Axon не виден");
            try {
                java.util.concurrent.TimeUnit.NANOSECONDS.sleep(Math.min(remaining, retryNanos));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private Optional<UUID> resolve(History history, Accepted request) {
        boolean busy = false;
        for (Event event : history.events()) {
            if (event.getName().equals("UpdateAccepted")) {
                Accepted previous = decode(event);
                if (previous.keyHash().equals(request.keyHash())) {
                    if (!previous.requestHash().equals(request.requestHash())) throw new Conflict("IDEMPOTENCY_CONFLICT");
                    return Optional.of(previous.operationId());
                }
                busy = true;
            } else if (event.getName().equals("DeviceReleased") || event.getName().equals("ManualReviewResolved")) {
                busy = false;
            }
        }
        if (busy) throw new Conflict("DEVICE_UPDATE_IN_PROGRESS");
        return Optional.empty();
    }

    public Optional<Accepted> accepted(UUID operationId) {
        return read(operation(operationId)).events().stream().filter(e -> e.getName().equals("UpdateAccepted"))
                .findFirst().map(this::decode);
    }

    public List<Pending> pending(long afterExclusive, int limit) {
        if (afterExclusive < -1 || limit < 1) throw new IllegalArgumentException("Недопустимая позиция или размер страницы");
        var request = SourceEventsRequest.newBuilder().setFromSequence(Math.max(0, afterExclusive)).addCriterion(criterion(QUEUE));
        var pending = new ArrayList<Pending>(limit);
        long end = System.nanoTime() + MILLISECONDS.toNanos(timeoutMs);
        try (var stream = channel.source(request.build())) {
            while (pending.size() < limit) {
                long remaining = end - System.nanoTime();
                if (remaining <= 0) throw new IllegalStateException("Истёк срок чтения очереди Axon");
                var response = stream.nextIfAvailable(remaining, java.util.concurrent.TimeUnit.NANOSECONDS);
                if (response == null) throw new IllegalStateException("Axon не вернул маркер согласованности");
                if (response.hasConsistencyMarker()) return List.copyOf(pending);
                if (!response.hasEvent()) continue;
                var sourced = response.getEvent();
                long position = sourced.getSequence();
                if (position <= afterExclusive) continue;
                Event event = sourced.getEvent();
                if (event.getName().equals("UpdateAccepted")) {
                    pending.add(new Pending(position, decode(event).operationId()));
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        return List.copyOf(pending);
    }

    private Accepted decode(Event event) {
        return mapper.readValue(event.getPayload().toByteArray(), Accepted.class);
    }

    private History read(Tag... tags) {
        return readUntil(System.nanoTime() + MILLISECONDS.toNanos(timeoutMs), tags);
    }

    private History readUntil(long end, Tag... tags) {
        if (end - System.nanoTime() <= 0) {
            throw new IllegalStateException("Истёк срок чтения Axon");
        }
        var request = SourceEventsRequest.newBuilder();
        for (var tag : tags) request.addCriterion(criterion(tag));
        var events = new ArrayList<Event>();
        try (var stream = channel.source(request.build())) {
            while (true) {
                long remaining = end - System.nanoTime();
                if (remaining <= 0) throw new IllegalStateException("Истёк срок чтения Axon");
                var response = stream.nextIfAvailable(Math.min(remaining, MILLISECONDS.toNanos(timeoutMs)),
                        java.util.concurrent.TimeUnit.NANOSECONDS);
                if (response == null) throw new IllegalStateException("Axon не вернул маркер согласованности");
                if (response.hasConsistencyMarker()) return new History(events, response.getConsistencyMarker());
                if (response.hasEvent()) events.add(response.getEvent().getEvent());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private boolean append(long marker, String name, Object payload, List<Tag> guard, List<Tag> tags) {
        return appendUntil(System.nanoTime() + MILLISECONDS.toNanos(timeoutMs), marker, name, payload, guard, tags);
    }

    private boolean appendUntil(long end, long marker, String name, Object payload, List<Tag> guard, List<Tag> tags) {
        var condition = ConsistencyCondition.newBuilder().setConsistencyMarker(marker);
        guard.forEach(t -> condition.addCriterion(criterion(t)));
        var event = Event.newBuilder().setIdentifier(UUID.randomUUID().toString()).setTimestamp(System.currentTimeMillis())
                .setName(name).setVersion("1").setPayload(ByteString.copyFrom(mapper.writeValueAsBytes(payload)));
        try {
            var record = TaggedEvent.newBuilder().addAllTag(tags).setEvent(event).build();
            long remaining = end - System.nanoTime();
            if (remaining <= 0) throw new IllegalStateException("Истёк срок записи Axon");
            var ack = channel.append(condition.build(), record).get(remaining, java.util.concurrent.TimeUnit.NANOSECONDS);
            if (ack.getTransactionSize() != 1) throw new IllegalStateException("Нет подтверждения Axon");
            return true;
        } catch (ExecutionException e) {
            if (String.valueOf(e.getCause().getMessage()).contains("ConsistencyConditionException")) return false;
            throw new IllegalStateException(e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private String digest(String... parts) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(mapper.writeValueAsBytes(parts)));
        } catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }

    private static Tag operation(UUID id) { return tag("agent-operation", id.toString()); }
    private static Tag tag(String name, String value) {
        return Tag.newBuilder().setKey(ByteString.copyFromUtf8(name)).setValue(ByteString.copyFromUtf8(value)).build();
    }
    private static Criterion criterion(Tag tag) {
        return Criterion.newBuilder().setTagsAndNames(TagsAndNamesCriterion.newBuilder().addTag(tag)).build();
    }
}
