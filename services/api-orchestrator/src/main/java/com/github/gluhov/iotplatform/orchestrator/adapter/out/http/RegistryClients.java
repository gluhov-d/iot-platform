package com.github.gluhov.iotplatform.orchestrator.adapter.out.http;

import com.github.gluhov.iotplatform.deviceservice.api.DevicesApi;
import com.github.gluhov.iotplatform.deviceservice.api.model.DeviceResponse;
import com.github.gluhov.iotplatform.eventservice.api.EventsApi;
import com.github.gluhov.iotplatform.eventservice.api.model.EventPage;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import java.time.OffsetDateTime;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.support.WebClientAdapter;
import org.springframework.web.service.invoker.HttpServiceProxyFactory;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Component
public final class RegistryClients {
    private final WebClient.Builder webClientBuilder;
    private final ServiceTokenClient serviceTokens;
    private final OutboundPolicy outboundPolicy;
    private final String deviceUrl;
    private final String eventUrl;

    public RegistryClients(WebClient.Builder webClientBuilder, ServiceTokenClient serviceTokens,
                           OutboundPolicy outboundPolicy,
                           @Value("${downstream.device-url}") String deviceUrl,
                           @Value("${downstream.event-url}") String eventUrl) {
        this.webClientBuilder = webClientBuilder;
        this.serviceTokens = serviceTokens;
        this.outboundPolicy = outboundPolicy;
        this.deviceUrl = deviceUrl;
        this.eventUrl = eventUrl;
    }

    public Mono<DeviceResponse> device(String id) {
        return outboundPolicy.call("device-service", true, () -> withToken("device-service", token ->
                Mono.fromCallable(() -> devices(token).getDeviceById(id).getBody())
                        .subscribeOn(Schedulers.boundedElastic())));
    }

    public Mono<EventPage> events(String id, OffsetDateTime from, OffsetDateTime to, Integer limit, String cursor) {
        return outboundPolicy.call("event-service", true, () -> withToken("event-service", token ->
                Mono.fromCallable(() -> events(token).listDeviceEvents(id, from, to, limit, cursor).getBody())
                        .subscribeOn(Schedulers.boundedElastic())));
    }

    private <T> Mono<T> withToken(String target, java.util.function.Function<String, Mono<T>> request) {
        return serviceTokens.token(target).onErrorMap(error -> new AuthorizationFailure(target, error))
                .flatMap(request);
    }

    private DevicesApi devices(String token) {
        WebClient client = client(deviceUrl, token);
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client)).build().createClient(DevicesApi.class);
    }

    private EventsApi events(String token) {
        WebClient client = client(eventUrl, token);
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client)).build().createClient(EventsApi.class);
    }

    private WebClient client(String baseUrl, String token) {
        return webClientBuilder.clone().baseUrl(baseUrl)
                .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token).build();
    }

    public static final class AuthorizationFailure extends RuntimeException {
        public AuthorizationFailure(String target, Throwable cause) {
            super("Не удалось получить служебный токен для " + target, cause);
        }
    }
}
