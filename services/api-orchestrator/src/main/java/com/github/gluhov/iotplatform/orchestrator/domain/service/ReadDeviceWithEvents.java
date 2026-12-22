package com.github.gluhov.iotplatform.orchestrator.domain.service;

import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public final class ReadDeviceWithEvents {
    public record Query(String deviceId, OffsetDateTime from, OffsetDateTime to, Integer limit, String cursor) {}
    public record Card(String id, String tenant, String type, String status, String name, String firmware,
                       String os, String osVersion) {}
    public record Item(String id, long timestamp, String type) {}
    public record Page(List<Item> items, String cursor) {
        public Page { items = List.copyOf(items); }
    }
    public record Result(Card card, Page history) {}
    public static final class UnavailableHistory extends RuntimeException {}
    public static final class InvalidQuery extends RuntimeException {}

    private final Function<String, Mono<Card>> devices;
    private final Function<Query, Mono<Page>> events;

    public ReadDeviceWithEvents(Function<String, Mono<Card>> devices, Function<Query, Mono<Page>> events) {
        this.devices = devices;
        this.events = events;
    }

    public Mono<Card> device(String id) {
        return devices.apply(id).filter(card -> Objects.equals(card.id(), id))
                .switchIfEmpty(Mono.error(new IllegalStateException("Некорректная карточка устройства")));
    }

    public Mono<Result> execute(Query query) {
        Duration interval = Duration.between(query.from(), query.to());
        if (interval.isNegative() || interval.isZero() || interval.compareTo(Duration.ofDays(31)) > 0
                || query.limit() != null && (query.limit() < 1 || query.limit() > 100)) {
            return Mono.error(new InvalidQuery());
        }
        return device(query.deviceId()).flatMap(card -> events.apply(query)
                .switchIfEmpty(Mono.error(new IllegalStateException("Отсутствует страница событий")))
                .map(page -> new Result(card, page))
                .onErrorResume(UnavailableHistory.class, ignored -> Mono.just(new Result(card, null))));
    }
}
