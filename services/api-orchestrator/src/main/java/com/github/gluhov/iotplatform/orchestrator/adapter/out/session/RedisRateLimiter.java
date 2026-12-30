package com.github.gluhov.iotplatform.orchestrator.adapter.out.session;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

public final class RedisRateLimiter {
    private static final String KEY_PREFIX = "api-orchestrator:rate-limit:";
    private static final DefaultRedisScript<Long> RATE_LIMIT_SCRIPT = new DefaultRedisScript<>("""
            local max_retry = 0
            for i, key in ipairs(KEYS) do
              local count = redis.call('INCR', key)
              if count == 1 then redis.call('PEXPIRE', key, ARGV[1]) end
              local ttl = redis.call('PTTL', key)
              local limit = tonumber(ARGV[i + 1])
              if count > limit then
                local retry = math.max(1, math.ceil(ttl / 1000))
                if retry > max_retry then max_retry = retry end
              end
            end
            return max_retry
            """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final Duration window;
    private final Duration timeout;
    private final int ipLimit;
    private final int accountLimit;
    private final int startLimit;

    public RedisRateLimiter(ReactiveStringRedisTemplate redis, Duration window, Duration timeout,
                            int ipLimit, int accountLimit, int startLimit) {
        this.redis = Objects.requireNonNull(redis);
        this.window = Objects.requireNonNull(window);
        this.timeout = Objects.requireNonNull(timeout);
        if (window.isZero() || window.isNegative() || window.toMillis() <= 0
                || timeout.isZero() || timeout.isNegative()
                || ipLimit <= 0 || accountLimit <= 0 || startLimit <= 0) {
            throw new IllegalArgumentException("Rate limit settings must be positive");
        }
        this.ipLimit = ipLimit;
        this.accountLimit = accountLimit;
        this.startLimit = startLimit;
    }

    public Mono<Long> login(String ip, String account) {
        String normalizedAccount = Objects.requireNonNull(account).trim().toLowerCase(Locale.ROOT);
        return increment(List.of(key("login-ip", Objects.requireNonNull(ip)), key("login-account", normalizedAccount)),
                List.of(ipLimit, accountLimit));
    }

    public Mono<Long> start(String subject) {
        return increment(List.of(key("start", Objects.requireNonNull(subject))), List.of(startLimit));
    }

    private Mono<Long> increment(List<String> keys, List<Integer> limits) {
        Object[] args = new Object[limits.size() + 1];
        args[0] = Long.toString(window.toMillis());
        for (int i = 0; i < limits.size(); i++) args[i + 1] = Integer.toString(limits.get(i));
        return redis.execute(RATE_LIMIT_SCRIPT, keys, args)
                .next()
                .switchIfEmpty(Mono.error(new IllegalStateException("Redis rate limit script returned no result")))
                .timeout(timeout);
    }

    private static String key(String kind, String value) {
        return KEY_PREFIX + kind + ":" + digest(value);
    }

    private static String digest(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }
}
